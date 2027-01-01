package cli

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lesomnus/shale/cmd"
	"github.com/lesomnus/shale/internal/storage"
)

// A size or a watermark the node cannot read is refused at start, naming
// the key. Dropped, a sink's capacity would mean "none declared", and the
// sink would count the whole filesystem as its own (§22.2).
func TestStorageConfigRefusesWhatItCannotRead(t *testing.T) {
	for name, tc := range map[string]struct {
		set  func(c *cmd.Config)
		want string
	}{
		"capacity, the Kubernetes spelling": {
			func(c *cmd.Config) { c.Storage.Sinks = []cmd.SinkConfig{{Path: "/srv/shale", Capacity: "200Gi"}} },
			`storage.sinks[0] (/srv/shale): capacity: "200Gi" is not a size`,
		},
		"capacity, words": {
			func(c *cmd.Config) {
				c.Storage.Sinks = []cmd.SinkConfig{{Path: "/srv/a", Capacity: "1TiB"}, {Path: "/srv/b", Capacity: "200 gigabytes"}}
			},
			`storage.sinks[1] (/srv/b): capacity: "200 gigabytes" is not a size`,
		},
		"capacity, a percentage": {
			func(c *cmd.Config) { c.Storage.Sinks = []cmd.SinkConfig{{Path: "/srv/shale", Capacity: "50%"}} },
			`"50%" is not a size`,
		},
		"capacity, negative": {
			func(c *cmd.Config) { c.Storage.Sinks = []cmd.SinkConfig{{Path: "/srv/shale", Capacity: "-1GiB"}} },
			`"-1GiB" is not a size`,
		},
		"part_size": {
			func(c *cmd.Config) { c.Storage.PartSize = "16Mi" },
			`storage.part_size: "16Mi" is not a size`,
		},
		"part_buffer_pool": {
			func(c *cmd.Config) { c.Storage.PartBufferPool = "lots" },
			`storage.part_buffer_pool: "lots" is not a size`,
		},
		"read_chunk": {
			func(c *cmd.Config) { c.Storage.ReadChunk = "-4MiB" },
			`storage.read_chunk: "-4MiB" is not a size`,
		},
		"a watermark as a percentage": {
			func(c *cmd.Config) { c.Storage.WatermarkLow = 5 },
			`storage.watermark_low: 5 is not a fraction between 0 and 1`,
		},
		"a negative watermark": {
			func(c *cmd.Config) { c.Storage.WatermarkCritical = -0.03 },
			`storage.watermark_critical: -0.03 is not a fraction between 0 and 1`,
		},
		"a watermark of one": {
			func(c *cmd.Config) { c.Storage.WatermarkTarget = 1 },
			`storage.watermark_target: 1 is not a fraction between 0 and 1`,
		},
		"critical over low": {
			func(c *cmd.Config) { c.Storage.WatermarkCritical = 0.06 },
			`watermarks critical 0.06, low 0.05, target 0.08 are not in that order`,
		},
		"low over target": {
			func(c *cmd.Config) { c.Storage.WatermarkLow = 0.2 },
			`watermarks critical 0.03, low 0.2, target 0.08 are not in that order`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			var c cmd.Config
			tc.set(&c)
			_, err := storageConfig(&c)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// What parsed before still does, and what is absent is the default.
func TestStorageConfigReadsSizesAndWatermarks(t *testing.T) {
	var c cmd.Config
	nc, err := storageConfig(&c)
	require.NoError(t, err)
	require.Equal(t, storage.DefaultLimits, nc.Limits)
	require.Equal(t, storage.DefaultWatermarks, nc.Marks)

	c.Storage.PartSize = "64KiB"
	c.Storage.PartBufferPool = "128KiB"
	c.Storage.ReadChunk = "1MB"
	c.Storage.WatermarkCritical = 0.05
	c.Storage.WatermarkLow = 0.10
	c.Storage.WatermarkTarget = 0.15
	c.Storage.Sinks = []cmd.SinkConfig{
		{Path: "/srv/a", Capacity: "200GiB"},
		{Path: "/srv/b"},
		{Path: "/srv/c", Capacity: "1073741824"},
	}
	nc, err = storageConfig(&c)
	require.NoError(t, err)
	require.Equal(t, 64<<10, nc.Limits.PartSize)
	require.Equal(t, int64(128<<10), nc.Limits.PartBufferPool)
	require.Equal(t, 1_000_000, nc.Limits.ReadChunk)
	require.Equal(t, storage.Watermarks{Critical: 0.05, Low: 0.10, Target: 0.15}, nc.Marks)
	require.Len(t, nc.Sinks, 3)
	require.Equal(t, int64(200<<30), nc.Sinks[0].Capacity)
	require.Zero(t, nc.Sinks[1].Capacity, "none declared: the filesystem's")
	require.Equal(t, int64(1<<30), nc.Sinks[2].Capacity)
}
