// Package testing provides end-to-end test orchestration and execution.
package testing

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2" // ClickHouse driver registration
	"github.com/ethpandaops/xatu-cbt/internal/config"
	"github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

const executionTypeScheduled = "scheduled"

// testSchedule is how often every transformation runs in tests unless
// overrides.tests.yaml says otherwise.
const testSchedule = 5 * time.Second

// settleMargin is added to a test's slowest incremental schedule to give its
// settle period: how long its incremental transformations must go without
// writing, and without a running insert, before a test whose models are all
// complete is done. An incremental model is complete after its first interval
// but may have more to process. CBT's scheduler ticks once a second and its
// task queues poll about once a second each, so the next interval's insert
// starts up to a few seconds after its schedule fires.
const settleMargin = 3 * time.Second

// CBTEngine manages CBT engine lifecycle and transformation execution.
// This is the concrete implementation without an interface abstraction.
type CBTEngine struct {
	clickhouseURL string
	redisURL      string
	modelsDir     string
	externalDir   string
	log           logrus.FieldLogger
	config        *TestConfig
	modelCache    *ModelCache

	// Track running containers for cleanup
	runningContainers   []string
	runningContainersMu sync.Mutex

	// Pool of Redis DB numbers (1-15) for isolation between concurrent CBT containers.
	// Each CBT container gets its own Redis DB to prevent task queue conflicts.
	redisDBPool chan int
}

// Config represents the structure of the CBT YAML configuration file.
// This is the format expected by the CBT Docker container.
type cbtConfig struct {
	ClickHouse struct {
		URL         string `yaml:"url"`
		Cluster     string `yaml:"cluster,omitempty"`
		LocalSuffix string `yaml:"localSuffix,omitempty"`
		Admin       struct {
			Incremental struct {
				Database string `yaml:"database"`
				Table    string `yaml:"table"`
			} `yaml:"incremental"`
			Scheduled struct {
				Database string `yaml:"database"`
				Table    string `yaml:"table"`
			} `yaml:"scheduled"`
		} `yaml:"admin"`
	} `yaml:"clickhouse"`
	Redis struct {
		URL    string `yaml:"url"`
		Prefix string `yaml:"prefix"`
	} `yaml:"redis"`
	Models struct {
		External struct {
			DefaultCluster  string   `yaml:"defaultCluster,omitempty"`
			DefaultDatabase string   `yaml:"defaultDatabase,omitempty"`
			Paths           []string `yaml:"paths"`
		} `yaml:"external"`
		Transformations struct {
			DefaultDatabase string   `yaml:"defaultDatabase,omitempty"`
			Paths           []string `yaml:"paths"`
		} `yaml:"transformations"`
		Env       map[string]string          `yaml:"env,omitempty"`
		Overrides map[string]*modelOverrides `yaml:"overrides,omitempty"`
	} `yaml:"models"`
	Scheduler struct {
		Concurrency int `yaml:"concurrency"`
	} `yaml:"scheduler"`
	Worker struct {
		Concurrency int `yaml:"concurrency"`
	} `yaml:"worker"`
}

// modelOverrides contains per-model configuration overrides.
type modelOverrides struct {
	Config struct {
		Lag       *int              `yaml:"lag,omitempty"`
		Schedule  string            `yaml:"schedule,omitempty"`
		Schedules map[string]string `yaml:"schedules,omitempty"`
	} `yaml:"config"`
}

// NewCBTEngine creates a new CBT engine manager.
func NewCBTEngine(
	log logrus.FieldLogger,
	cfg *TestConfig,
	modelCache *ModelCache,
	clickhouseURL,
	redisURL,
	modelsDir string,
) *CBTEngine {
	if cfg == nil {
		cfg = DefaultTestConfig()
	}

	// Create Redis DB pool with numbers 1-15 (max 15 concurrent, DB 0 reserved).
	// This ensures each concurrent CBT container gets its own Redis DB for task isolation.
	poolSize := cfg.CBTConcurrency
	if poolSize > 15 {
		poolSize = 15 // Redis only has DBs 0-15, reserve 0
	}

	redisDBPool := make(chan int, poolSize)
	for i := 1; i <= poolSize; i++ {
		redisDBPool <- i
	}

	return &CBTEngine{
		clickhouseURL: clickhouseURL,
		redisURL:      redisURL,
		modelsDir:     modelsDir,
		externalDir:   filepath.Join(modelsDir, "external"),
		log:           log.WithField("component", "cbt_engine"),
		config:        cfg,
		modelCache:    modelCache,
		redisDBPool:   redisDBPool,
	}
}

// Start initializes the CBT engine.
func (e *CBTEngine) Start(_ context.Context) error {
	e.log.Debug("starting cbt engine")
	return nil
}

// Stop cleans up the CBT engine resources.
func (e *CBTEngine) Stop() error {
	e.log.Debug("stopping cbt engine")

	// Kill all running containers
	e.runningContainersMu.Lock()
	containers := make([]string, len(e.runningContainers))
	copy(containers, e.runningContainers)
	e.runningContainersMu.Unlock()

	for _, containerName := range containers {
		e.log.WithField("container", containerName).Debug("cleaning up CBT container")

		killCmd := exec.Command("docker", "kill", containerName) //nolint:gosec // G204: Docker command with trusted container name
		_ = killCmd.Run()                                        // Ignore errors - container may already be stopped

		rmCmd := exec.Command("docker", "rm", "-f", containerName) //nolint:gosec // G204: Docker command with trusted container name
		if err := rmCmd.Run(); err != nil {
			e.log.WithError(err).WithField("container", containerName).Warn("failed to remove container")
		}
	}

	return nil
}

// flushRedisDB flushes a specific Redis database to clear stale data.
// This is called when acquiring a DB number from the pool to ensure clean state.
func (e *CBTEngine) flushRedisDB(ctx context.Context, dbNum int) error {
	// Use redis-cli -n to select the DB, then FLUSHDB to clear it.
	// dbNum is from a controlled pool (1-15), not user input.
	dbNumStr := fmt.Sprintf("%d", dbNum)
	args := redisComposeArgs("-n", dbNumStr, "FLUSHDB")

	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: args are from trusted internal pool

	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("redis FLUSHDB failed: %w (output: %s)", err, string(output))
	}

	e.log.WithField("redisDB", dbNum).Debug("flushed redis database")

	return nil
}

// RunTransformations executes CBT transformations for specified models.
func (e *CBTEngine) RunTransformations(
	ctx context.Context,
	network,
	dbName,
	externalDB string,
	allModels,
	transformationModels []string,
) error {
	// Acquire a Redis DB number from the pool for isolation.
	// This ensures each concurrent CBT container uses a separate Redis database.
	var redisDB int
	select {
	case redisDB = <-e.redisDBPool:
		defer func() { e.redisDBPool <- redisDB }()
	case <-ctx.Done():
		return ctx.Err()
	}

	// Flush the Redis DB to clear any stale data from previous tests.
	// This is critical because DB numbers are reused from a pool.
	if err := e.flushRedisDB(ctx, redisDB); err != nil {
		return fmt.Errorf("flushing redis DB %d: %w", redisDB, err)
	}

	logCtx := e.log.WithFields(logrus.Fields{
		"database":   dbName,
		"externalDB": externalDB,
		"models":     len(transformationModels),
		"redisDB":    redisDB,
	})
	logCtx.Info("running transformations")

	start := time.Now()

	// Generate CBT config using all models (includes dependencies)
	tmpDir, err := os.MkdirTemp("", "cbt-config-*")
	if err != nil {
		return fmt.Errorf("creating temp directory: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	// Use local variable for config path to avoid race condition.
	// Multiple concurrent tests share the same CBTEngine instance.
	configPath := filepath.Join(tmpDir, "config.yml")
	overrides := e.buildTestOverrides(allModels)

	if err := e.generateConfig(network, dbName, externalDB, allModels, overrides, redisDB, configPath); err != nil {
		return fmt.Errorf("generating CBT config: %w", err)
	}

	// Execute CBT via docker, but only wait for test models
	if err := e.runDockerCBT(ctx, network, dbName, externalDB, transformationModels, configPath, e.settlePeriod(allModels, overrides)); err != nil {
		return fmt.Errorf("running CBT docker: %w", err)
	}

	logCtx.WithFields(logrus.Fields{
		"duration": time.Since(start),
	}).Info("transformations completed")

	return nil
}

// generateConfig generates a CBT config file for specific models.
func (e *CBTEngine) generateConfig(
	network, dbName, externalDB string,
	models []string,
	overrides map[string]*modelOverrides,
	redisDB int,
	outputPath string,
) error {
	// Build model paths separated by type.
	externalPaths, transformationPaths, err := e.buildModelPaths(models)
	if err != nil {
		return fmt.Errorf("building model paths: %w", err)
	}

	cfg := &cbtConfig{}

	clickhouseHTTPURL := strings.Replace(e.clickhouseURL, "clickhouse://", "http://", 1)

	// Replace localhost with container hostname and adjust ports for Docker network access.
	containerEndpoint := fmt.Sprintf("%s:%s", config.ClickHouseContainer, config.ClickHouseContainerHTTPPort)
	clickhouseHTTPURL = strings.Replace(clickhouseHTTPURL, "localhost:9000", containerEndpoint, 1)
	clickhouseHTTPURL = strings.Replace(clickhouseHTTPURL, "localhost:8123", containerEndpoint, 1)
	cfg.ClickHouse.URL = clickhouseHTTPURL

	// Configure cluster settings for transformation models in CBT cluster
	cfg.ClickHouse.Cluster = config.CBTClusterName
	cfg.ClickHouse.LocalSuffix = config.ClickHouseLocalSuffix

	// Configure admin tables
	cfg.ClickHouse.Admin.Incremental.Database = dbName
	cfg.ClickHouse.Admin.Incremental.Table = "admin_cbt_incremental"
	cfg.ClickHouse.Admin.Scheduled.Database = dbName
	cfg.ClickHouse.Admin.Scheduled.Table = "admin_cbt_scheduled"

	// Configure Redis with isolated database per concurrent CBT container.
	// Each container gets its own Redis DB (1-15) to prevent task queue conflicts.
	redisContainerEndpoint := fmt.Sprintf("%s:%s", config.RedisContainerName, config.RedisContainerPort)
	redisURL := strings.Replace(e.redisURL, "localhost:6380", redisContainerEndpoint, 1)
	redisURL = strings.Replace(redisURL, "localhost:6379", redisContainerEndpoint, 1)
	cfg.Redis.URL = fmt.Sprintf("%s/%d", redisURL, redisDB)
	cfg.Redis.Prefix = fmt.Sprintf("test:%s:", dbName)

	// Set model paths and default databases
	cfg.Models.External.Paths = externalPaths
	cfg.Models.External.DefaultCluster = config.XatuClusterName
	cfg.Models.External.DefaultDatabase = externalDB
	cfg.Models.Transformations.Paths = transformationPaths
	cfg.Models.Transformations.DefaultDatabase = dbName

	// Set global environment variables
	cfg.Models.Env = map[string]string{
		"NETWORK":                                network,
		"EXTERNAL_MODEL_MIN_TIMESTAMP":           "0",
		"EXTERNAL_MODEL_MIN_BLOCK":               "0",
		"EXTERNAL_MODEL_SCAN_SIZE_BLOCK":         "50000000",
		"DATA_COLUMN_AVAILABILITY_LOOKBACK_DAYS": "3650", // 10 years for tests.
		"EXTERNAL_DATABASE":                      externalDB,
		"GENESIS_TIMESTAMP":                      genesisTimestampForNetwork(network),
	}

	// Configure for fast test execution
	cfg.Scheduler.Concurrency = 10
	cfg.Worker.Concurrency = 10

	// Add test-optimized overrides
	cfg.Models.Overrides = overrides

	// Template config with database name
	e.templateConfig(cfg, dbName)

	// Write config to file
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("marshaling config: %w", err)
	}

	if err := os.WriteFile(outputPath, data, 0o644); err != nil { //nolint:gosec // G306: Config file with standard permissions
		return fmt.Errorf("writing config file: %w", err)
	}

	e.log.WithFields(logrus.Fields{
		"external":        len(externalPaths),
		"transformations": len(transformationPaths),
	}).Debug("generated cbt config")

	return nil
}

// buildModelPaths converts model names to file paths for CBT, separated by type
func (e *CBTEngine) buildModelPaths(models []string) (externalPaths, transformationPaths []string, err error) {
	externalPaths = make([]string, 0)
	transformationPaths = make([]string, 0)

	transformationDir := filepath.Join(e.modelsDir, "transformations")

	for _, modelName := range models {
		// Try transformation directory first (.sql)
		transformPath := filepath.Join(transformationDir, modelName+".sql")
		if _, statErr := os.Stat(transformPath); statErr == nil {
			transformationPaths = append(transformationPaths, path.Join("/models/transformations", modelName+".sql"))
			continue
		}

		// Try transformation directory (.yml)
		transformYmlPath := filepath.Join(transformationDir, modelName+".yml")
		if _, statErr := os.Stat(transformYmlPath); statErr == nil {
			transformationPaths = append(transformationPaths, path.Join("/models/transformations", modelName+".yml"))
			continue
		}

		// Try external directory (.sql)
		externalPath := filepath.Join(e.externalDir, modelName+".sql")
		if _, statErr := os.Stat(externalPath); statErr == nil {
			externalPaths = append(externalPaths, path.Join("/models/external", modelName+".sql"))
			continue
		}

		// Try external directory (.yml)
		externalYmlPath := filepath.Join(e.externalDir, modelName+".yml")
		if _, statErr := os.Stat(externalYmlPath); statErr == nil {
			externalPaths = append(externalPaths, path.Join("/models/external", modelName+".yml"))
			continue
		}

		return nil, nil, fmt.Errorf("model %s not found in external or transformation directories", modelName) //nolint:err113 // Include model name for debugging
	}

	return externalPaths, transformationPaths, nil
}

// templateConfig applies database-specific templating to config
func (e *CBTEngine) templateConfig(cfg *cbtConfig, dbName string) {
	cfg.ClickHouse.URL = strings.ReplaceAll(cfg.ClickHouse.URL, "${NETWORK_NAME}", dbName)

	if !strings.Contains(cfg.Redis.Prefix, dbName) {
		e.log.WithField("database", dbName).Warn("Redis prefix does not contain database name")
	}
}

// buildTestOverrides creates test-optimized overrides for all models.
// Auto-generates sensible defaults using the model cache:
//   - External models: lag=0 (test data covers limited ranges)
//   - Scheduled transformations: schedule every testSchedule
//   - Incremental transformations: forwardfill/backfill every testSchedule
//
// If overrides.tests.yaml exists, those entries take precedence over auto-generated defaults.
func (e *CBTEngine) buildTestOverrides(models []string) map[string]*modelOverrides {
	allOverrides := make(map[string]*modelOverrides, len(models))

	// Auto-generate defaults from model cache
	for _, modelName := range models {
		if e.modelCache.GetExternalModel(modelName) != nil {
			lag := 0
			allOverrides[modelName] = &modelOverrides{}
			allOverrides[modelName].Config.Lag = &lag

			continue
		}

		if tm := e.modelCache.GetTransformationModel(modelName); tm != nil {
			override := &modelOverrides{}
			every := "@every " + testSchedule.String()

			switch tm.ExecutionType {
			case executionTypeScheduled:
				override.Config.Schedule = every
			default: // incremental or anything else
				override.Config.Schedules = map[string]string{
					"forwardfill": every,
					"backfill":    every,
				}
			}

			allOverrides[modelName] = override
		}
	}

	e.log.WithField("auto_generated", len(allOverrides)).Debug("generated test overrides from model cache")

	// Apply overrides.tests.yaml on top (if it exists)
	overridesPath := "overrides.tests.yaml"

	data, err := os.ReadFile(overridesPath) //nolint:gosec // G304: Trusted path for test overrides
	if err != nil {
		return allOverrides
	}

	var overridesConfig struct {
		Models struct {
			Overrides map[string]*modelOverrides `yaml:"overrides"`
		} `yaml:"models"`
	}

	if err := yaml.Unmarshal(data, &overridesConfig); err != nil {
		e.log.WithError(err).Warn("failed to parse overrides.tests.yaml, using auto-generated overrides only")

		return allOverrides
	}

	// File overrides win over auto-generated defaults
	for modelName, override := range overridesConfig.Models.Overrides {
		allOverrides[modelName] = override
	}

	e.log.WithFields(logrus.Fields{
		"from_file":      len(overridesConfig.Models.Overrides),
		"auto_generated": len(allOverrides) - len(overridesConfig.Models.Overrides),
	}).Info("applied overrides.tests.yaml on top of auto-generated defaults")

	return allOverrides
}

// runDockerCBT runs CBT in a docker container
func (e *CBTEngine) runDockerCBT(
	ctx context.Context,
	network,
	dbName,
	externalDB string,
	models []string,
	configPath string,
	settle time.Duration,
) error {
	e.log.WithFields(logrus.Fields{
		"network":  network,
		"database": dbName,
	}).Debug("starting cbt")

	absConfigPath, err := filepath.Abs(configPath)
	if err != nil {
		return fmt.Errorf("getting absolute config path: %w", err)
	}

	absModelsDir, err := filepath.Abs(e.modelsDir)
	if err != nil {
		return fmt.Errorf("getting absolute models path: %w", err)
	}

	// Use UnixNano to avoid container name collisions when tests start within the same second
	containerName := fmt.Sprintf("xatu-cbt-test-%d", time.Now().UnixNano())
	args := []string{
		"run",
		"--rm",
		"--name", containerName,
		"--network", e.config.DockerNetwork,
		"-e", fmt.Sprintf("NETWORK=%s", network),
		"-e", fmt.Sprintf("EXTERNAL_DATABASE=%s", externalDB),
		"-v", fmt.Sprintf("%s:/config/config.yml", absConfigPath),
		"-v", fmt.Sprintf("%s:/models", absModelsDir),
		e.config.DockerImage,
		"--config", "/config/config.yml",
	}

	execCtx, cancel := context.WithTimeout(ctx, e.config.ExecutionTimeout)
	defer cancel()

	cmd := exec.CommandContext(execCtx, "docker", args...) //nolint:gosec // G204: Docker command with controlled arguments

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("starting docker command: %w", err)
	}

	e.runningContainersMu.Lock()
	e.runningContainers = append(e.runningContainers, containerName)
	e.runningContainersMu.Unlock()

	defer func() {
		killCmd := exec.Command("docker", "kill", containerName) //nolint:gosec // G204: Docker cleanup with trusted container name
		_ = killCmd.Run()

		rmCmd := exec.Command("docker", "rm", "-f", containerName) //nolint:gosec // G204: Docker cleanup with trusted container name
		_ = rmCmd.Run()

		e.runningContainersMu.Lock()
		for i, name := range e.runningContainers {
			if name == containerName {
				e.runningContainers = append(e.runningContainers[:i], e.runningContainers[i+1:]...)
				break
			}
		}
		e.runningContainersMu.Unlock()
	}()

	if err := e.waitForTransformations(ctx, dbName, models, settle); err != nil {
		e.log.WithError(err).Warn("error waiting for transformations, continuing anyway")
	}

	return nil
}

// waitForTransformations polls admin tables until all transformation models have been
// processed by CBT. Once a model appears in admin tables, CBT has executed it.
// Correctness (row counts, data quality) is validated by assertions, not here.
func (e *CBTEngine) waitForTransformations(ctx context.Context, dbName string, models []string, settle time.Duration) error {
	allModels := make(map[string]bool)

	for _, model := range models {
		if e.modelCache.IsTransformationModel(model) {
			allModels[model] = true
		}
	}

	if len(allModels) == 0 {
		e.log.Debug("no transformation models to wait for")
		return nil
	}

	e.log.WithFields(logrus.Fields{
		"total":    len(allModels),
		"database": dbName,
		"settle":   settle,
	}).Info("waiting for transformations to complete")

	conn, err := sql.Open("clickhouse", e.clickhouseURL)
	if err != nil {
		return fmt.Errorf("opening clickhouse connection: %w", err)
	}
	defer func() { _ = conn.Close() }()

	timeout := time.NewTimer(e.config.TransformationWaitTimeout)
	defer timeout.Stop()

	if err := e.waitForAdminTables(ctx, conn, dbName, timeout); err != nil {
		return fmt.Errorf("waiting for admin tables: %w", err)
	}

	return e.pollUntilAllCompleted(ctx, conn, dbName, allModels, settle, timeout)
}

// pollUntilAllCompleted polls admin tables until all models are complete and the
// incremental models have settled (see settleMargin), or until timeout.
//
// An incremental model counts as complete after its first interval, so without
// the settle check assertions could read a model part way through its fixtures,
// or a scheduled model built from fewer rows than its dependencies end up with.
func (e *CBTEngine) pollUntilAllCompleted(
	ctx context.Context,
	conn *sql.DB,
	dbName string,
	allModels map[string]bool,
	settle time.Duration,
	timeout *time.Timer,
) error {
	ticker := time.NewTicker(e.config.PollInterval)
	defer ticker.Stop()

	// readyAt persists across polls; see checkTransformationProgress.
	readyAt := make(map[string]time.Time, len(allModels))

	var lastWrite time.Time

	lastActive := time.Now()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout.C:
			pending, _, _ := e.checkTransformationProgress(ctx, conn, dbName, allModels, readyAt)

			return fmt.Errorf( //nolint:err113 // Dynamic timeout message
				"timeout waiting for transformations: %v still pending, last write or insert %s ago, settle period %s",
				pending, time.Since(lastActive).Round(time.Second), settle)
		case <-ticker.C:
			pending, latestWrite, err := e.checkTransformationProgress(ctx, conn, dbName, allModels, readyAt)
			if err != nil {
				continue
			}

			running, err := e.countRunningInserts(ctx, conn, dbName)
			if err != nil {
				e.log.WithError(err).Debug("error counting running inserts")

				continue
			}

			if running > 0 || !latestWrite.Equal(lastWrite) {
				lastWrite = latestWrite
				lastActive = time.Now()
			}

			if len(pending) == 0 && time.Since(lastActive) >= settle {
				return nil
			}
		}
	}
}

// checkTransformationProgress checks admin tables and returns the pending models
// and the latest time any incremental model wrote.
//
// readyAt records, for each scheduled model, the start time of the first run
// seen to complete. It must persist across polls: a scheduled model keeps
// re-running, so its latest start time keeps moving, and a scheduled dependent
// on the same schedule (e.g. both "@every 5s") ticks at the same instant and
// would never start strictly after it.
func (e *CBTEngine) checkTransformationProgress(
	ctx context.Context,
	conn *sql.DB,
	dbName string,
	allModels map[string]bool,
	readyAt map[string]time.Time,
) ([]string, time.Time, error) {
	// incrementalTimes maps each incremental model to when it last wrote data;
	// presence in the map means it has processed at least one interval.
	incrementalTimes, err := e.getModelTimes(ctx, conn, dbName, "admin_cbt_incremental", "updated_date_time")
	if err != nil {
		e.log.WithError(err).Debug("error checking incremental models")
		return nil, time.Time{}, err
	}

	// scheduledTimes maps each scheduled model to its latest run start time.
	scheduledTimes, err := e.getModelTimes(ctx, conn, dbName, "admin_cbt_scheduled", "start_date_time")
	if err != nil {
		e.log.WithError(err).Debug("error checking scheduled models")
		return nil, time.Time{}, err
	}

	// A scheduled model is only "complete" once every transformation dependency
	// is complete AND it has run since that dependency produced its data.
	//
	// CBT scheduled tasks skip dependency validation and fire on the first
	// scheduler tick (cold-start last-run is the zero time), so a scheduled
	// model otherwise runs - and is recorded in the admin table - before its
	// incremental dependencies have inserted any rows, and the harness would
	// treat that empty first run as success. Walking the real dependency graph
	// and requiring a later run gates each layer (incremental -> fct -> dim)
	// correctly and avoids the race. Recursion is memoised; the model DAG is
	// acyclic.
	memo := make(map[string]bool, len(allModels))

	var isComplete func(model string) bool

	isComplete = func(model string) bool {
		if v, ok := memo[model]; ok {
			return v
		}

		// Guard against cycles (should not happen in a valid DAG).
		memo[model] = false

		tm := e.modelCache.GetTransformationModel(model)
		if tm == nil {
			return false
		}

		var result bool

		if tm.ExecutionType != executionTypeScheduled {
			// Incremental: complete once it has processed an interval.
			_, result = incrementalTimes[model]
		} else if runTime, ran := scheduledTimes[model]; ran {
			var depsReady time.Time

			depsReady, result = e.depsReadyBefore(tm, runTime, isComplete, incrementalTimes, readyAt)

			// Move readyAt when a dependency has produced data since it was set,
			// so this model's own dependents wait for its run over that data.
			if prev, seen := readyAt[model]; result && (!seen || !prev.After(depsReady)) {
				readyAt[model] = runTime
			}
		}

		memo[model] = result

		return result
	}

	var pending []string

	for model := range allModels {
		if !isComplete(model) {
			pending = append(pending, model)
		}
	}

	e.log.WithFields(logrus.Fields{
		"completed": fmt.Sprintf("[%v/%v]", len(allModels)-len(pending), len(allModels)),
		"pending":   pending,
	}).Debug("transformation progress")

	return pending, latest(incrementalTimes), nil
}

// depsReadyBefore reports whether every transformation dependency of tm is
// complete with its data ready before runTime, and returns the latest time a
// dependency's data became ready.
func (e *CBTEngine) depsReadyBefore(
	tm *ModelMetadata,
	runTime time.Time,
	isComplete func(model string) bool,
	incrementalTimes, readyAt map[string]time.Time,
) (time.Time, bool) {
	var depsReady time.Time

	for _, dep := range tm.Dependencies {
		if !e.modelCache.IsTransformationModel(dep) {
			continue // external deps are seeded up front, always ready
		}

		if !isComplete(dep) {
			return depsReady, false
		}

		depReady := e.modelReadyTime(dep, incrementalTimes, readyAt)
		if !runTime.After(depReady) {
			return depsReady, false
		}

		if depReady.After(depsReady) {
			depsReady = depReady
		}
	}

	return depsReady, true
}

func latest(times map[string]time.Time) time.Time {
	var l time.Time

	for _, t := range times {
		if t.After(l) {
			l = t
		}
	}

	return l
}

// settlePeriod returns the settle period for a test of models run with
// overrides: the slowest "@every" schedule of its incremental models plus
// settleMargin.
func (e *CBTEngine) settlePeriod(models []string, overrides map[string]*modelOverrides) time.Duration {
	slowest := testSchedule

	for _, model := range models {
		tm := e.modelCache.GetTransformationModel(model)
		override := overrides[model]

		if tm == nil || tm.ExecutionType == executionTypeScheduled || override == nil {
			continue
		}

		for _, schedule := range override.Config.Schedules {
			every, err := time.ParseDuration(strings.TrimPrefix(schedule, "@every "))
			if err == nil && every > slowest {
				slowest = every
			}
		}
	}

	return slowest + settleMargin
}

// countRunningInserts returns how many INSERT queries into a table of dbName are
// running. A long interval writes its admin row only when it finishes.
func (e *CBTEngine) countRunningInserts(ctx context.Context, conn *sql.DB, dbName string) (uint64, error) {
	var running uint64

	err := conn.QueryRowContext(ctx,
		"SELECT count() FROM system.processes WHERE query_kind = 'Insert' AND multiSearchAny(query, ?)",
		[]string{dbName + "`.", dbName + "."}).Scan(&running)
	if err != nil {
		return 0, fmt.Errorf("counting running inserts: %w", err)
	}

	return running, nil
}

// modelReadyTime returns when a complete dependency's data became available: a
// scheduled model's first complete run start time, otherwise its incremental
// write time.
func (e *CBTEngine) modelReadyTime(model string, incrementalTimes, readyAt map[string]time.Time) time.Time {
	if tm := e.modelCache.GetTransformationModel(model); tm != nil && tm.ExecutionType == executionTypeScheduled {
		return readyAt[model]
	}

	return incrementalTimes[model]
}

// getModelTimes returns, per model, the latest value of timeColumn recorded in
// the given admin table.
func (e *CBTEngine) getModelTimes(ctx context.Context, conn *sql.DB, dbName, adminTable, timeColumn string) (map[string]time.Time, error) {
	query := fmt.Sprintf(`SELECT table, max(%s) FROM %s.%s GROUP BY table`, timeColumn, dbName, adminTable) //nolint:gosec // G201: Safe SQL with controlled identifiers

	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	times := make(map[string]time.Time)

	for rows.Next() {
		var (
			tableName string
			t         time.Time
		)

		if err := rows.Scan(&tableName, &t); err != nil {
			continue
		}

		times[tableName] = t
	}

	return times, nil
}

// waitForAdminTables waits for CBT admin tables to be created
func (e *CBTEngine) waitForAdminTables(
	ctx context.Context,
	conn *sql.DB,
	dbName string,
	timeout *time.Timer,
) error {
	ticker := time.NewTicker(e.config.AdminTablePollInterval)
	defer ticker.Stop()

	adminTables := []string{"admin_cbt_incremental", "admin_cbt_scheduled"}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout.C:
			return fmt.Errorf("timeout waiting for admin tables to be created") //nolint:err113 // Static timeout message
		case <-ticker.C:
			allExist := true
			for _, tableName := range adminTables {
				exists, err := e.tableExists(ctx, conn, dbName, tableName)
				if err != nil {
					e.log.WithError(err).WithField("table", tableName).Debug("error checking admin table existence")
					allExist = false
					break
				}
				if !exists {
					e.log.WithField("table", tableName).Debug("admin table does not exist yet")
					allExist = false
					break
				}
			}

			if allExist {
				// Verify tables are queryable
				for _, tableName := range adminTables {
					query := fmt.Sprintf(`SELECT count() FROM %s.%s LIMIT 1`, dbName, tableName) //nolint:gosec // G201: Safe SQL with controlled identifiers
					var count uint64
					if err := conn.QueryRowContext(ctx, query).Scan(&count); err != nil {
						e.log.WithError(err).WithField("table", tableName).Debug("table exists but not queryable yet")
						allExist = false
						break
					}
				}

				if allExist {
					time.Sleep(2 * time.Second)
					return nil
				}
			}
		}
	}
}

// tableExists checks if a table exists in the database
func (e *CBTEngine) tableExists(ctx context.Context, conn *sql.DB, dbName, tableName string) (bool, error) {
	query := fmt.Sprintf( //nolint:gosec // G201: Safe SQL with controlled identifiers
		`SELECT count()
		FROM system.tables
		WHERE database = '%s' AND name = '%s'`,
		dbName, tableName)

	var count uint64
	err := conn.QueryRowContext(ctx, query).Scan(&count)
	if err != nil {
		return false, err
	}

	return count > 0, nil
}

// genesisTimestampForNetwork returns the beacon chain genesis timestamp for a given network.
func genesisTimestampForNetwork(network string) string {
	switch network {
	case "mainnet":
		return "1606824023"
	case "sepolia":
		return "1655733600"
	case "hoodi":
		return "1742213400"
	default:
		return "0"
	}
}
