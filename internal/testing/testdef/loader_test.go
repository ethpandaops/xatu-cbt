package testdef

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

func TestLoadForModel_DatasetFixturesYieldToTheTestsOwn(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "mainnet", "datasets", "blocks.yaml"), `
external_data:
  canonical_beacon_block:
    url: https://example.com/dataset_block.parquet
    network_column: meta_network_name
  beacon_api_eth_v1_events_block:
    url: https://example.com/dataset_events.parquet
    network_column: meta_network_name
`)
	writeFile(t, filepath.Join(dir, "mainnet", "models", "fct_block.yaml"), `
model: fct_block
network: mainnet
dataset: blocks
external_data:
  canonical_beacon_block:
    url: https://example.com/own_block.parquet
    network_column: meta_network_name
    optional: true
assertions:
  - name: rows
    sql: SELECT 1 AS n
    expected: {n: 1}
`)

	definition, err := NewLoader(logrus.New(), dir).LoadForModel("mainnet", "fct_block")
	require.NoError(t, err)

	require.Equal(t, "https://example.com/own_block.parquet", definition.ExternalTable("canonical_beacon_block").URL)
	require.True(t, definition.ExternalTable("canonical_beacon_block").Optional)
	require.Equal(t, "https://example.com/dataset_events.parquet", definition.ExternalTable("beacon_api_eth_v1_events_block").URL)
	require.Nil(t, definition.ExternalTable("mempool_transaction"))
}

func TestLoadForModel_BadDatasetFails(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		dataset string
		file    string
	}{
		"missing":       {dataset: "nope"},
		"outside":       {dataset: "../models/blocks", file: "models/blocks.yaml"},
		"unknown field": {dataset: "blocks", file: "datasets/blocks.yaml"},
		"empty":         {dataset: "empty", file: "datasets/empty.yaml"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			writeFile(t, filepath.Join(dir, "mainnet", "datasets", "blocks.yaml"), `
external-data:
  canonical_beacon_block:
    url: https://example.com/block.parquet
`)
			writeFile(t, filepath.Join(dir, "mainnet", "datasets", "empty.yaml"), "external_data: {}\n")
			writeFile(t, filepath.Join(dir, "mainnet", "models", "blocks.yaml"), `
external_data:
  canonical_beacon_block:
    url: https://example.com/block.parquet
`)
			writeFile(t, filepath.Join(dir, "mainnet", "models", "fct_block.yaml"), `
model: fct_block
network: mainnet
dataset: `+tc.dataset+`
assertions:
  - name: rows
    sql: SELECT 1 AS n
    expected: {n: 1}
`)

			loader := NewLoader(logrus.New(), dir)

			_, err := loader.LoadForModel("mainnet", "fct_block")
			require.Error(t, err)

			_, err = loader.LoadAll("mainnet")
			require.Error(t, err, "test all fails instead of skipping the test")
		})
	}
}

func TestLoadAll_SnapshotsReplaceOtherTestsTransformations(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "mainnet", "snapshots.yaml"), `
snapshots:
  dim_client_release:
    url: https://example.com/dim_client_release.parquet
`)

	for _, model := range []string{"dim_client_release", "int_block_graffiti_release"} {
		writeFile(t, filepath.Join(dir, "mainnet", "models", model+".yaml"), `
model: `+model+`
network: mainnet
assertions:
  - name: rows
    sql: SELECT 1 AS n
    expected: {n: 1}
`)
	}

	definitions, err := NewLoader(logrus.New(), dir).LoadAll("mainnet")
	require.NoError(t, err)

	require.Equal(t, "https://example.com/dim_client_release.parquet", definitions["int_block_graffiti_release"].Snapshots["dim_client_release"].URL)
	require.Empty(t, definitions["dim_client_release"].Snapshots, "a test runs its own model")

	writeFile(t, filepath.Join(dir, "mainnet", "snapshots.yaml"), "snapshots:\n  dim_client_release: {}\n")

	_, err = NewLoader(logrus.New(), dir).LoadForModel("mainnet", "int_block_graffiti_release")
	require.ErrorIs(t, err, errSnapshotMissingURL)
}
