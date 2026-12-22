// Package testdef provides test definition loading and validation.
// Test definitions specify what tests to run (model specs, assertions, external data)
// as opposed to how to run them (see testing.TestDefinition for execution parameters).
package testdef

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

var (
	errModelNameRequired                 = errors.New("model name is required")
	errNetworkRequired                   = errors.New("network is required")
	errExternalTableMissingURL           = errors.New("external table missing URL")
	errExternalTableMissingNetworkColumn = errors.New("external table missing network_column")
	errAssertionMissingName              = errors.New("assertion missing name")
	errAssertionMissingSQL               = errors.New("assertion missing SQL")
	errAssertionMissingChecks            = errors.New("assertion must have either 'expected' values or 'assertions' checks")
	errTypedCheckMissingType             = errors.New("typed check missing type")
	errTypedCheckInvalidType             = errors.New("typed check has invalid type")
	errTypedCheckMissingColumn           = errors.New("typed check missing column")
	errTypedCheckMissingValue            = errors.New("typed check missing value")
	errDatasetNotFound                   = errors.New("dataset not found")
	errDatasetInvalidName                = errors.New("dataset must name a file in the network's datasets directory")
	errDatasetEmpty                      = errors.New("dataset has no external_data")
	errSnapshotMissingURL                = errors.New("snapshot missing URL")
)

// TestDefinition represents a complete per-model test specification.
// This defines what a test should do (model, data, assertions)
// rather than how it should execute (see testing.TestConfig).
type TestDefinition struct {
	Model        string                    `yaml:"model"`
	Network      string                    `yaml:"network"`
	ExternalData map[string]*ExternalTable `yaml:"external_data"`
	// Dataset names a file in tests/<network>/datasets whose external_data the
	// test shares with other tests. Tables the model's dependency graph reads
	// load from it unless ExternalData lists them.
	Dataset string `yaml:"dataset,omitempty"`
	// DatasetData is the external_data of Dataset, filled in by the loader.
	DatasetData map[string]*ExternalTable `yaml:"-"`
	// ExtraModels are other models run in the same databases as Model, so
	// assertions can compare their tables with Model's.
	ExtraModels []string     `yaml:"extra_models,omitempty"`
	Assertions  []*Assertion `yaml:"assertions"`
	// SkipWait lists transformations the fixtures cannot drive (such as a fill
	// buffer longer than the data window). The harness does not wait for them to
	// run and treats them as complete for their dependents.
	SkipWait []string `yaml:"skip_wait,omitempty"`
	// Snapshots maps transformations to copies of their tables, from
	// tests/<network>/snapshots.yaml. The test loads a snapshot in place of
	// running its transformation. A test always runs its own model.
	Snapshots map[string]*Snapshot `yaml:"-"`
}

// Snapshot is a parquet copy of a transformation's table.
type Snapshot struct {
	URL string `yaml:"url"`
}

// snapshots is tests/<network>/snapshots.yaml.
type snapshots struct {
	Snapshots map[string]*Snapshot `yaml:"snapshots"`
}

// ExternalTable returns the fixture for an external table: the test's own
// entry, else its dataset's, else nil.
func (d *TestDefinition) ExternalTable(name string) *ExternalTable {
	if table, ok := d.ExternalData[name]; ok {
		return table
	}

	return d.DatasetData[name]
}

// dataset is a file in tests/<network>/datasets.
type dataset struct {
	ExternalData map[string]*ExternalTable `yaml:"external_data"`
}

// ExternalTable defines parquet data for an external table.
type ExternalTable struct {
	URL           string `yaml:"url"`
	NetworkColumn string `yaml:"network_column"`
	Optional      bool   `yaml:"optional,omitempty"`
}

// Assertion represents a single SQL test.
// Supports two formats:
// 1. Exact match: Uses Expected map for exact value comparison
// 2. Typed checks: Uses Assertions list for comparison operators (>, <, >=, <=, ==, !=)
type Assertion struct {
	Name       string                 `yaml:"name"`
	SQL        string                 `yaml:"sql"`
	Expected   map[string]interface{} `yaml:"expected,omitempty"`   // Format 1: Exact match
	Assertions []*TypedCheck          `yaml:"assertions,omitempty"` // Format 2: Typed checks
}

// TypedCheck represents a typed assertion check with a comparison operator.
type TypedCheck struct {
	Type   string      `yaml:"type"`   // Comparison type: equals, greater_than, less_than, etc.
	Column string      `yaml:"column"` // Column name from SQL result
	Value  interface{} `yaml:"value"`  // Expected value to compare against
}

// Loader loads test definition files.
type Loader interface {
	LoadForModel(network, modelName string) (*TestDefinition, error)
	LoadAll(network string) (map[string]*TestDefinition, error)
	LoadForModels(network string, modelNames []string) (map[string]*TestDefinition, error)
}

type loader struct {
	baseDir string
	log     logrus.FieldLogger
}

// NewLoader creates a new test definition loader.
func NewLoader(log logrus.FieldLogger, baseDir string) Loader {
	return &loader{
		baseDir: baseDir,
		log:     log.WithField("component", "testdef_loader"),
	}
}

// LoadForModel loads a single model's test definition.
func (l *loader) LoadForModel(network, modelName string) (*TestDefinition, error) {
	path := l.buildPath(network, modelName)

	l.log.WithFields(logrus.Fields{
		"network": network,
		"model":   modelName,
		"path":    path,
	}).Debug("loading test definition for model")

	config, err := l.loadFile(path)
	if err != nil {
		return nil, fmt.Errorf("loading config from %s: %w", path, err)
	}

	if err := l.loadDataset(network, config); err != nil {
		return nil, fmt.Errorf("loading dataset for %s: %w", modelName, err)
	}

	if err := l.loadSnapshots(network, config); err != nil {
		return nil, fmt.Errorf("loading snapshots for %s: %w", modelName, err)
	}

	if err := l.validateDefinition(config); err != nil {
		return nil, fmt.Errorf("validating definition for %s: %w", modelName, err)
	}

	return config, nil
}

// LoadAll loads all model test definitions for a network.
func (l *loader) LoadAll(network string) (map[string]*TestDefinition, error) {
	dir := filepath.Join(l.baseDir, network, "models")

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading directory %s: %w", dir, err)
	}

	configs := make(map[string]*TestDefinition)

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".yaml") {
			continue
		}

		modelName := strings.TrimSuffix(entry.Name(), ".yaml")
		path := filepath.Join(dir, entry.Name())

		config, err := l.loadFile(path)
		if err != nil {
			l.log.WithError(err).WithField("file", entry.Name()).Warn("failed to load config, skipping")
			continue
		}

		if err := l.loadDataset(network, config); err != nil {
			return nil, fmt.Errorf("loading dataset for %s: %w", modelName, err)
		}

		if err := l.loadSnapshots(network, config); err != nil {
			return nil, fmt.Errorf("loading snapshots for %s: %w", modelName, err)
		}

		if err := l.validateDefinition(config); err != nil {
			l.log.WithError(err).WithField("model", modelName).Warn("invalid definition, skipping")
			continue
		}

		configs[modelName] = config
	}

	return configs, nil
}

// LoadForModels loads test definitions for specific models.
func (l *loader) LoadForModels(network string, modelNames []string) (map[string]*TestDefinition, error) {
	l.log.WithFields(logrus.Fields{
		"network": network,
		"models":  modelNames,
	}).Debug("loading test definitions for specific models")

	configs := make(map[string]*TestDefinition, len(modelNames))

	for _, modelName := range modelNames {
		config, err := l.LoadForModel(network, modelName)
		if err != nil {
			return nil, fmt.Errorf("loading config for %s: %w", modelName, err)
		}

		configs[modelName] = config
	}

	return configs, nil
}

// loadFile reads and parses a YAML test definition file
func (l *loader) loadFile(path string) (*TestDefinition, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: Reading test config from trusted paths
	if err != nil {
		return nil, fmt.Errorf("reading file: %w", err)
	}

	var config TestDefinition
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("parsing yaml: %w", err)
	}

	return &config, nil
}

// loadDataset fills in the definition's DatasetData from its Dataset file.
func (l *loader) loadDataset(network string, definition *TestDefinition) error {
	if definition.Dataset == "" {
		return nil
	}

	if filepath.Base(definition.Dataset) != definition.Dataset {
		return fmt.Errorf("%w: %s", errDatasetInvalidName, definition.Dataset)
	}

	path := filepath.Join(l.baseDir, network, "datasets", definition.Dataset+".yaml")

	data, err := os.ReadFile(path) //nolint:gosec // G304: Reading datasets from trusted paths
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %s", errDatasetNotFound, path)
	}

	if err != nil {
		return fmt.Errorf("reading dataset %s: %w", path, err)
	}

	var set dataset

	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)

	if err := decoder.Decode(&set); err != nil {
		return fmt.Errorf("parsing dataset %s: %w", path, err)
	}

	if len(set.ExternalData) == 0 {
		return fmt.Errorf("%w: %s", errDatasetEmpty, path)
	}

	definition.DatasetData = set.ExternalData

	return nil
}

// loadSnapshots fills in the definition's Snapshots from the network's
// snapshots.yaml, if it has one, leaving out the definition's own model.
func (l *loader) loadSnapshots(network string, definition *TestDefinition) error {
	path := filepath.Join(l.baseDir, network, "snapshots.yaml")

	data, err := os.ReadFile(path) //nolint:gosec // G304: Reading snapshots from trusted paths
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("reading snapshots %s: %w", path, err)
	}

	var set snapshots

	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)

	if err := decoder.Decode(&set); err != nil {
		return fmt.Errorf("parsing snapshots %s: %w", path, err)
	}

	definition.Snapshots = make(map[string]*Snapshot, len(set.Snapshots))

	for model, snapshot := range set.Snapshots {
		if snapshot == nil || snapshot.URL == "" {
			return fmt.Errorf("%w: %s", errSnapshotMissingURL, model)
		}

		if model != definition.Model {
			definition.Snapshots[model] = snapshot
		}
	}

	return nil
}

// validateDefinition ensures the test definition is valid.
//
//nolint:gocyclo // conditionals in loop, fine.
func (l *loader) validateDefinition(definition *TestDefinition) error {
	if definition.Model == "" {
		return errModelNameRequired
	}

	if definition.Network == "" {
		return errNetworkRequired
	}

	// Validate external data, the test's own and its dataset's
	for _, tables := range []map[string]*ExternalTable{definition.ExternalData, definition.DatasetData} {
		for tableName, extData := range tables {
			if extData == nil || extData.URL == "" {
				return fmt.Errorf("%w: %s", errExternalTableMissingURL, tableName)
			}

			if extData.NetworkColumn == "" {
				return fmt.Errorf("%w: %s", errExternalTableMissingNetworkColumn, tableName)
			}
		}
	}

	// Validate assertions
	if len(definition.Assertions) == 0 {
		l.log.WithField("model", definition.Model).Warn("no assertions defined for model")
	}

	for i, assertion := range definition.Assertions {
		if assertion.Name == "" {
			return fmt.Errorf("%w at index %d", errAssertionMissingName, i)
		}

		if assertion.SQL == "" {
			return fmt.Errorf("%w: %s", errAssertionMissingSQL, assertion.Name)
		}

		// Must have either Expected (exact match) OR Assertions (typed checks)
		hasExpected := len(assertion.Expected) > 0
		hasTypedChecks := len(assertion.Assertions) > 0

		if !hasExpected && !hasTypedChecks {
			return fmt.Errorf("%w: %s", errAssertionMissingChecks, assertion.Name)
		}

		// Validate typed checks if present
		if hasTypedChecks {
			if err := l.validateTypedChecks(assertion.Name, assertion.Assertions); err != nil {
				return err
			}
		}
	}

	return nil
}

// validateTypedChecks validates typed assertion checks
func (l *loader) validateTypedChecks(assertionName string, checks []*TypedCheck) error {
	validTypes := map[string]bool{
		"equals":                true,
		"equal":                 true,
		"not_equals":            true,
		"not_equal":             true,
		"greater_than":          true,
		"gt":                    true,
		"greater_than_or_equal": true,
		"gte":                   true,
		"less_than":             true,
		"lt":                    true,
		"less_than_or_equal":    true,
		"lte":                   true,
	}

	for i, check := range checks {
		if check.Type == "" {
			return fmt.Errorf("%w: assertion %s, check %d", errTypedCheckMissingType, assertionName, i)
		}

		if !validTypes[check.Type] {
			return fmt.Errorf("%w: assertion %s, check %d has type '%s' (must be one of: equals, not_equals, greater_than, greater_than_or_equal, less_than, less_than_or_equal)",
				errTypedCheckInvalidType, assertionName, i, check.Type)
		}

		if check.Column == "" {
			return fmt.Errorf("%w: assertion %s, check %d", errTypedCheckMissingColumn, assertionName, i)
		}

		if check.Value == nil {
			return fmt.Errorf("%w: assertion %s, check %d", errTypedCheckMissingValue, assertionName, i)
		}
	}

	return nil
}

// buildPath constructs the file path for a model's test definition
func (l *loader) buildPath(network, modelName string) string {
	return filepath.Join(l.baseDir, network, "models", modelName+".yaml")
}
