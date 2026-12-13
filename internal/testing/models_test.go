package testing

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ethpandaops/xatu-cbt/internal/testing/testdef"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestParseModel_CrossDatabaseKeepsFilenameAsModelName(t *testing.T) {
	t.Parallel()

	modelPath := filepath.Join(t.TempDir(), "observoor_cpu_utilization.sql")

	content := `---
database: observoor
table: cpu_utilization
---
SELECT 1
`
	require.NoError(t, os.WriteFile(modelPath, []byte(content), 0o600))

	cache := NewModelCache(logrus.New())
	model, err := cache.parseModel(modelPath, ModelTypeExternal)
	require.NoError(t, err)

	require.Equal(t, "observoor_cpu_utilization", model.Name)
	require.Equal(t, "observoor", model.SourceDB)
	require.Equal(t, "cpu_utilization", model.SourceTable)
}

func writeModel(t *testing.T, dir, name, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
}

func TestResolveTestDependencies_ExtraModelsAndDataset(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	external := filepath.Join(root, "external")
	transformations := filepath.Join(root, "transformations")

	for _, table := range []string{"blocks", "relays", "unused"} {
		writeModel(t, external, table+".sql", "---\ntable: "+table+"\n---\nSELECT 1\n")
	}

	writeModel(t, transformations, "by_entity.sql", "---\ntable: by_entity\ntype: incremental\ndependencies:\n  - \"{{external}}.blocks\"\n---\nSELECT 1\n")
	writeModel(t, transformations, "by_client.sql", "---\ntable: by_client\ntype: incremental\ndependencies:\n  - \"{{transformation}}.client_blocks\"\n---\nSELECT 1\n")
	writeModel(t, transformations, "client_blocks.sql", "---\ntable: client_blocks\ntype: incremental\ndependencies:\n  - \"{{external}}.blocks\"\n  - \"{{external}}.relays\"\n---\nSELECT 1\n")

	cache := NewModelCache(logrus.New())
	require.NoError(t, cache.LoadAll(t.Context(), external, transformations))

	fixture := func(name string) *testdef.ExternalTable {
		return &testdef.ExternalTable{URL: "https://example.com/" + name, NetworkColumn: "meta_network_name"}
	}

	deps, err := cache.ResolveTestDependencies(&testdef.TestDefinition{
		Model:       "by_entity",
		ExtraModels: []string{"by_client"},
		DatasetData: map[string]*testdef.ExternalTable{
			"blocks": fixture("dataset_blocks"),
			"relays": fixture("dataset_relays"),
			"unused": fixture("dataset_unused"),
		},
		ExternalData: map[string]*testdef.ExternalTable{"blocks": fixture("own_blocks")},
	})
	require.NoError(t, err)

	require.ElementsMatch(t, []string{"by_entity", "by_client", "client_blocks"}, extractModelNames(deps.TransformationModels))
	require.ElementsMatch(t, []string{"blocks", "relays"}, deps.ExternalTables)
	require.Equal(t, map[string]string{
		"blocks": "https://example.com/own_blocks",
		"relays": "https://example.com/dataset_relays",
	}, deps.ParquetURLs)

	_, err = cache.ResolveTestDependencies(&testdef.TestDefinition{Model: "by_entity", ExtraModels: []string{"blocks"}})
	require.ErrorIs(t, err, errExtraModelNotTransformation)

	_, err = cache.ResolveTestDependencies(&testdef.TestDefinition{Model: "blocks", ExtraModels: []string{"by_client"}})
	require.ErrorIs(t, err, errExtraModelsOnExternal)

	_, err = cache.ResolveTestDependencies(&testdef.TestDefinition{Model: "by_client", SkipWait: []string{"client_blocks"}})
	require.NoError(t, err, "a skip_wait model in the graph")

	for _, skipped := range []string{"by_entity", "blocks", "client_blocs"} {
		_, err = cache.ResolveTestDependencies(&testdef.TestDefinition{Model: "by_client", SkipWait: []string{skipped}})
		require.ErrorIs(t, err, errSkipWaitNotInGraph, skipped)
	}
}
