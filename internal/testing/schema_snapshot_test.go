package testing

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestMigrationIDsOrderByNumericVersion(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	for _, name := range []string{"10_c.up.sql", "9_b.up.sql", "002_a.up.sql", "002_a.down.sql", "notes.up.sql"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("SELECT 1;"), 0o600))
	}

	ids, err := migrationIDs(dir)
	require.NoError(t, err)
	require.Len(t, ids, 3)
	require.Regexp(t, `^002_a\.up\.sql:`, ids[0])
	require.Regexp(t, `^9_b\.up\.sql:`, ids[1])
	require.Regexp(t, `^10_c\.up\.sql:`, ids[2])
}

func TestRestoreSchemaSnapshotIgnoresSnapshotsThatAreNotAPrefix(t *testing.T) {
	t.Parallel()

	current := []string{"1_a.up.sql:aaa", "2_b.up.sql:bbb"}

	tests := []struct {
		name       string
		migrations []string
	}{
		{name: "an applied migration was edited", migrations: []string{"1_a.up.sql:changed"}},
		{name: "snapshot has migrations the checkout lacks", migrations: []string{"1_a.up.sql:aaa", "2_b.up.sql:bbb", "3_c.up.sql:ccc"}},
		{name: "empty snapshot", migrations: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			manager := &DatabaseManager{schemaCacheDir: t.TempDir(), log: logrus.New(), config: DefaultTestConfig()}
			target := &migrationTarget{database: "cbt_template", migrationsTable: "schema_migrations_cbt_template"}

			data, err := json.Marshal(schemaSnapshot{
				Migrations: tt.migrations,
				Tables:     []snapshotTable{{Name: "t", Engine: "MergeTree", Create: "CREATE TABLE cbt_template.t (v UInt8) ENGINE = MergeTree ORDER BY v"}},
			})
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(manager.schemaSnapshotPath(target), data, 0o600))

			// target.conn is nil: restoring would panic, so reaching the assertion
			// proves no table was created.
			version, err := manager.restoreSchemaSnapshot(context.Background(), manager.log, target, current)
			require.NoError(t, err)
			require.Zero(t, version)
		})
	}
}
