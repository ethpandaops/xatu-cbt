package testing

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestParquetCacheGet_LocalFixtureIsCopiedByContent(t *testing.T) {
	t.Parallel()

	fixture := filepath.Join(t.TempDir(), "fct_block.parquet")
	require.NoError(t, os.WriteFile(fixture, []byte("first"), 0o600))

	cacheDir := t.TempDir()
	cache := NewParquetCache(logrus.New(), DefaultTestConfig(), cacheDir, 0, NewCollector(logrus.New()))

	first, err := cache.Get(t.Context(), fixture, "fct_block")
	require.NoError(t, err)
	require.Equal(t, cacheDir, filepath.Dir(first))

	content, err := os.ReadFile(first)
	require.NoError(t, err)
	require.Equal(t, "first", string(content))

	require.NoError(t, os.WriteFile(fixture, []byte("second"), 0o600))

	second, err := cache.Get(t.Context(), fixture, "fct_block")
	require.NoError(t, err)
	require.NotEqual(t, first, second, "an edited fixture is copied again")

	content, err = os.ReadFile(second)
	require.NoError(t, err)
	require.Equal(t, "second", string(content))
}
