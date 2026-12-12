package testing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ethpandaops/xatu-cbt/internal/config"
	"github.com/golang-migrate/migrate/v4"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

const schemaRestoreWorkers = 20

// schemaSnapshot is the schema a list of migrations produced. Creating its
// tables directly takes seconds, where replaying hundreds of ON CLUSTER
// migrations takes minutes.
type schemaSnapshot struct {
	// Migrations identifies the applied up migrations, in order, as
	// "<file name>:<sha256 of its contents>".
	Migrations []string `json:"migrations"`
	// ServerVersion is the ClickHouse version that rendered the CREATE
	// statements; another version may render or accept them differently.
	ServerVersion string          `json:"server_version"`
	Tables        []snapshotTable `json:"tables"`
}

type snapshotTable struct {
	Name   string `json:"name"`
	Engine string `json:"engine"`
	Create string `json:"create"`
}

// restoreFreshDatabase restores the cached schema snapshot into target, which
// has no migrations applied yet, and records the snapshot's version so only
// newer migrations run.
func (m *DatabaseManager) restoreFreshDatabase(
	ctx context.Context,
	log logrus.FieldLogger,
	mig *migrate.Migrate,
	target *migrationTarget,
	ids []string,
) error {
	version, err := m.restoreSchemaSnapshot(ctx, log, target, ids)
	if err != nil || version == 0 {
		return err
	}

	if err := mig.Force(int(version)); err != nil { //nolint:gosec // G115: Migration versions are small
		return fmt.Errorf("recording restored migration version: %w", err)
	}

	return nil
}

// restoreSchemaSnapshot creates the tables of the cached snapshot for target when
// the snapshot's migrations are a prefix of ids, and returns the version of its
// last migration. It returns 0 when there is no usable snapshot.
func (m *DatabaseManager) restoreSchemaSnapshot(ctx context.Context, log logrus.FieldLogger, target *migrationTarget, ids []string) (uint, error) {
	snapshot, err := readSchemaSnapshot(m.schemaSnapshotPath(target))
	if err != nil || len(snapshot.Migrations) == 0 || len(snapshot.Migrations) > len(ids) ||
		!slices.Equal(snapshot.Migrations, ids[:len(snapshot.Migrations)]) {
		return 0, nil //nolint:nilerr // A missing or stale snapshot means replaying every migration.
	}

	serverVersion, err := m.serverVersion(ctx, target)
	if err != nil {
		return 0, err
	}

	if snapshot.ServerVersion != serverVersion {
		log.Infof("schema snapshot is from ClickHouse %s, not %s; replaying migrations", snapshot.ServerVersion, serverVersion)

		return 0, nil
	}

	version, err := migrationVersion(snapshot.Migrations[len(snapshot.Migrations)-1])
	if err != nil {
		return 0, err
	}

	start := time.Now()

	tables := make([]snapshotTable, 0, len(snapshot.Tables))
	views := make([]snapshotTable, 0)

	for _, table := range snapshot.Tables {
		if strings.HasSuffix(table.Engine, "View") {
			views = append(views, table)
		} else {
			tables = append(tables, table)
		}
	}

	// Views select from tables, so they are created once every table exists.
	for _, batch := range [][]snapshotTable{tables, views} {
		if err := m.createSnapshotTables(ctx, target, batch); err != nil {
			return 0, err
		}
	}

	log.Infof("restored %d tables from schema snapshot in %s, %d newer migrations to apply",
		len(snapshot.Tables), time.Since(start).Round(time.Millisecond), len(ids)-len(snapshot.Migrations))

	return version, nil
}

func (m *DatabaseManager) createSnapshotTables(ctx context.Context, target *migrationTarget, tables []snapshotTable) error {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(schemaRestoreWorkers)

	for _, table := range tables {
		g.Go(func() error {
			stmt := m.modifyCreateTableForClone(table.Create, target.database, target.database, table.Name, table.Name, target.cluster)
			if !strings.Contains(stmt, " ON CLUSTER ") {
				return fmt.Errorf("%w: %s.%s", errSnapshotStatement, target.database, table.Name)
			}

			queryCtx, cancel := context.WithTimeout(gctx, m.config.QueryTimeout)
			defer cancel()

			if _, err := target.conn.ExecContext(queryCtx, stmt); err != nil {
				return fmt.Errorf("creating %s.%s from schema snapshot: %w", target.database, table.Name, err)
			}

			return nil
		})
	}

	return g.Wait()
}

var errSnapshotStatement = errors.New("schema snapshot statement could not be made ON CLUSTER")

// serverVersion returns the version of the ClickHouse server target runs on.
func (m *DatabaseManager) serverVersion(ctx context.Context, target *migrationTarget) (string, error) {
	queryCtx, cancel := context.WithTimeout(ctx, m.config.QueryTimeout)
	defer cancel()

	var version string
	if err := target.conn.QueryRowContext(queryCtx, "SELECT version()").Scan(&version); err != nil {
		return "", fmt.Errorf("reading ClickHouse version: %w", err)
	}

	return version, nil
}

// saveSchemaSnapshot records the schema of target after applying ids.
func (m *DatabaseManager) saveSchemaSnapshot(ctx context.Context, log logrus.FieldLogger, target *migrationTarget, ids []string) error {
	path := m.schemaSnapshotPath(target)

	serverVersion, err := m.serverVersion(ctx, target)
	if err != nil {
		return err
	}

	if existing, readErr := readSchemaSnapshot(path); readErr == nil &&
		existing.ServerVersion == serverVersion && slices.Equal(existing.Migrations, ids) {
		return nil
	}

	queryCtx, cancel := context.WithTimeout(ctx, m.config.QueryTimeout)
	defer cancel()

	// Names starting with "." are inner tables ClickHouse creates for views itself.
	rows, err := target.conn.QueryContext(queryCtx,
		"SELECT name, engine, create_table_query FROM system.tables "+
			"WHERE database = ? AND NOT startsWith(name, ?) AND NOT startsWith(name, '.') ORDER BY name",
		target.database, config.SchemaMigrationsPrefix)
	if err != nil {
		return fmt.Errorf("listing tables of %s: %w", target.database, err)
	}
	defer func() { _ = rows.Close() }()

	snapshot := schemaSnapshot{Migrations: ids, ServerVersion: serverVersion}

	for rows.Next() {
		var table snapshotTable
		if scanErr := rows.Scan(&table.Name, &table.Engine, &table.Create); scanErr != nil {
			return fmt.Errorf("scanning table of %s: %w", target.database, scanErr)
		}

		snapshot.Tables = append(snapshot.Tables, table)
	}

	if err = rows.Err(); err != nil {
		return fmt.Errorf("listing tables of %s: %w", target.database, err)
	}

	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("encoding schema snapshot: %w", err)
	}

	if err := os.MkdirAll(m.schemaCacheDir, 0o755); err != nil { //nolint:gosec // G301: Cache directory with standard permissions
		return fmt.Errorf("creating schema cache directory: %w", err)
	}

	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil { //nolint:gosec // G306: Cache file with standard permissions
		return fmt.Errorf("writing schema snapshot: %w", err)
	}

	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("writing schema snapshot: %w", err)
	}

	log.Infof("saved schema snapshot of %d tables to %s", len(snapshot.Tables), path)

	return nil
}

func (m *DatabaseManager) schemaSnapshotPath(target *migrationTarget) string {
	return filepath.Join(m.schemaCacheDir, target.database+"."+target.migrationsTable+".json")
}

func readSchemaSnapshot(path string) (*schemaSnapshot, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: Path built from the cache directory and database name
	if err != nil {
		return nil, err
	}

	var snapshot schemaSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, fmt.Errorf("parsing schema snapshot %s: %w", path, err)
	}

	return &snapshot, nil
}

// migrationIDs identifies the up migrations in dir, ordered by version. Like
// golang-migrate, it ignores files whose names don't start with a version.
func migrationIDs(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading migration directory: %w", err)
	}

	type migration struct {
		version uint
		id      string
	}

	migrations := make([]migration, 0, len(entries))

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".up.sql") {
			continue
		}

		version, versionErr := migrationVersion(entry.Name())
		if versionErr != nil {
			continue
		}

		content, err := os.ReadFile(filepath.Join(dir, entry.Name())) //nolint:gosec // G304: Migration files from trusted repositories
		if err != nil {
			return nil, fmt.Errorf("reading migration file %s: %w", entry.Name(), err)
		}

		sum := sha256.Sum256(content)
		id := entry.Name() + ":" + hex.EncodeToString(sum[:])

		migrations = append(migrations, migration{version: version, id: id})
	}

	sort.Slice(migrations, func(i, j int) bool { return migrations[i].version < migrations[j].version })

	ids := make([]string, len(migrations))
	for i, mig := range migrations {
		ids[i] = mig.id
	}

	return ids, nil
}

var errMigrationVersion = errors.New("migration file name has no version prefix")

func migrationVersion(id string) (uint, error) {
	prefix, _, _ := strings.Cut(id, "_")

	version, err := strconv.ParseUint(prefix, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %s", errMigrationVersion, id)
	}

	return uint(version), nil
}
