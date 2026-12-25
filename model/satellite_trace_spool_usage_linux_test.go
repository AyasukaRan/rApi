//go:build linux

package model

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSatelliteTraceSpoolRefreshAtCapacity(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	require.NoError(t, err)
	defer root.Close()
	dir, err := root.Open(".")
	require.NoError(t, err)
	defer dir.Close()
	require.NoError(t, root.WriteFile("body.tmp", []byte("data"), 0600))

	watch := satelliteTraceSpoolUsageWatch{fd: -1}
	defer watch.close()
	usage, err := watch.load(root, dir)
	require.NoError(t, err)
	require.GreaterOrEqual(t, watch.fd, 0)
	// Model the rest of a full spool without creating a huge test file.
	const background = int64(satelliteTraceSpoolMaxBytes - 4)
	usage.files["unchanged.gz"] = background
	usage.bytes += background

	require.NoError(t, root.Rename("body.tmp", "body.gz"))
	require.True(t, watch.refresh(root), "publishing a counted temporary file must not invalidate the index")
	assert.EqualValues(t, satelliteTraceSpoolMaxBytes, usage.bytes)
	assert.Equal(t, map[string]int64{"unchanged.gz": background, "body.gz": 4}, usage.files)

	require.NoError(t, root.Remove("body.gz"))
	require.True(t, watch.refresh(root))
	require.Equal(t, background, usage.bytes)
	// Each file fits alone. In either traversal order a partial commit would
	// incorrectly charge the first file before rejecting the second one.
	require.NoError(t, root.WriteFile("next.tmp", []byte("one"), 0600))
	require.NoError(t, root.WriteFile("other.gz", []byte("two"), 0600))
	require.False(t, watch.refresh(root), "an actual capacity excess must invalidate the index")
	assert.Equal(t, background, usage.bytes)
	assert.Equal(t, map[string]int64{"unchanged.gz": background}, usage.files)
}
