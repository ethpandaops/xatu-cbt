package testing

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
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

	info, err := os.Stat(first)
	require.NoError(t, err)
	require.NotZero(t, info.Mode().Perm()&0o004, "ClickHouse reads the cache as another user")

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

func TestParquetCacheGet_ConcurrentLocalFixtureReadsSeeTheWholeFile(t *testing.T) {
	t.Parallel()

	data := bytes.Repeat([]byte("parquet"), 64<<10)
	fixture := filepath.Join(t.TempDir(), "fct_block.parquet")
	require.NoError(t, os.WriteFile(fixture, data, 0o600))

	cache := NewParquetCache(logrus.New(), DefaultTestConfig(), t.TempDir(), 0, NewCollector(logrus.New()))

	var wg sync.WaitGroup

	for range 16 {
		wg.Go(func() {
			path, err := cache.Get(t.Context(), fixture, "fct_block")
			if !assert.NoError(t, err) {
				return
			}

			content, err := os.ReadFile(path)
			if assert.NoError(t, err) {
				assert.True(t, bytes.Equal(content, data), "read %d of %d bytes", len(content), len(data))
			}
		})
	}

	wg.Wait()
}
