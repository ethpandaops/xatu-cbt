package testdef

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestLoadForModel_ResolvesRepositoryFixturesFromTheNetworkDirectory(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	modelsDir := filepath.Join(dir, "mainnet", "models")
	require.NoError(t, os.MkdirAll(modelsDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(modelsDir, "fct_block.yaml"), []byte(`
model: fct_block
network: mainnet
external_data:
  canonical_beacon_block:
    url: fixtures/canonical_beacon_block.parquet
    network_column: meta_network_name
  beacon_api_eth_v1_events_block:
    url: https://example.com/events.parquet
    network_column: meta_network_name
assertions:
  - name: rows
    sql: SELECT 1 AS n
    expected: {n: 1}
`), 0o600))

	definition, err := NewLoader(logrus.New(), dir).LoadForModel("mainnet", "fct_block")
	require.NoError(t, err)

	require.Equal(t, filepath.Join(dir, "mainnet", "fixtures", "canonical_beacon_block.parquet"), definition.ExternalData["canonical_beacon_block"].URL)
	require.Equal(t, "https://example.com/events.parquet", definition.ExternalData["beacon_api_eth_v1_events_block"].URL)
}
