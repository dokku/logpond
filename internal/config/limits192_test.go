package config

import (
	"strings"
	"testing"
)

// #192: expected_load and the limit overrides.

func TestLoad_ExpectedLoadDefaults(t *testing.T) {
	t.Setenv("LOGPOND_CONFIG", "")
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	if c.ExpectedLoad.EventSize != "1KB" || c.ExpectedLoad.EventsPerSecond != 1000 {
		t.Errorf("expected_load = %+v", c.ExpectedLoad)
	}
	if c.MemoryLimits != (MemoryLimits{}) || c.Storage != (Storage{}) {
		t.Errorf("overrides not empty: %+v %+v", c.MemoryLimits, c.Storage)
	}
}

func TestLoad_ExpectedLoadEnv(t *testing.T) {
	for k, v := range map[string]string{
		"LOGPOND_EXPECTED_LOAD_EVENT_SIZE":          "4KB",
		"LOGPOND_EXPECTED_LOAD_EVENTS_PER_SECOND":   "5000",
		"LOGPOND_MEMORY_LIMITS_SEAL":                "256MB",
		"LOGPOND_STORAGE_CHECKPOINT_THRESHOLD":      "20MB",
		"LOGPOND_STORAGE_SEAL_CHECKPOINT_THRESHOLD": "40MB",
		"LOGPOND_STORAGE_ACTIVE_ROW_GROUP_ROWS":     "6144",
		"LOGPOND_STORAGE_DISK_RESERVE":              "5GB",
	} {
		t.Setenv(k, v)
	}
	c, err := Load("")
	if err != nil {
		t.Fatal(err)
	}
	want := Storage{CheckpointThreshold: "20MB", SealCheckpointThreshold: "40MB", ActiveRowGroupRows: 6144, DiskReserve: "5GB"}
	if c.ExpectedLoad != (ExpectedLoad{"4KB", 5000}) || c.MemoryLimits.Seal != "256MB" || c.Storage != want {
		t.Errorf("got %+v %+v %+v", c.ExpectedLoad, c.MemoryLimits, c.Storage)
	}
}

func TestValidate_Limits(t *testing.T) {
	cases := []struct {
		mut  func(*Config)
		want string
	}{
		{func(c *Config) { c.ExpectedLoad.EventSize = "big" }, "expected_load.event_size"},
		{func(c *Config) { c.ExpectedLoad.EventSize = "0" }, "expected_load.event_size"},
		{func(c *Config) { c.ExpectedLoad.EventSize = "33MB" }, "expected_load.event_size"},
		{func(c *Config) { c.ExpectedLoad.EventsPerSecond = 0 }, "expected_load.events_per_second"},
		{func(c *Config) { c.ExpectedLoad.EventsPerSecond = 1_000_001 }, "expected_load.events_per_second"},
		{func(c *Config) { c.MemoryLimits.Seal = "lots" }, "memory_limits.seal"},
		{func(c *Config) { c.Storage.CheckpointThreshold = "lots" }, "storage.checkpoint_threshold"},
		{func(c *Config) { c.Storage.SealCheckpointThreshold = "-1MB" }, "storage.seal_checkpoint_threshold"},
		{func(c *Config) { c.MemoryLimits.RingBuffer = "4000000TB" }, "memory_limits.ring_buffer: must be at most 1PiB"},
		{func(c *Config) { c.MemoryLimits.IngestRequests = "1e30" }, "memory_limits.ingest_requests"},
		{func(c *Config) { c.MemoryLimits.DuckDB = "2000TB" }, "memory_limits.duckdb: must be at most 1PiB"},
		{func(c *Config) { c.Storage.DiskReserve = "plenty" }, "storage.disk_reserve"},
		{func(c *Config) { c.Storage.ActiveRowGroupRows = 1024 }, "storage.active_row_group_rows"},
		{func(c *Config) { c.Storage.ActiveRowGroupRows = 3000 }, "storage.active_row_group_rows"},
		{func(c *Config) { c.Storage.ActiveRowGroupRows = 124928 }, "storage.active_row_group_rows"},
		{func(c *Config) { c.MemoryLimits.SealedReads = "63MB" }, "memory_limits.sealed_reads: must be at least 64MB"},
		{func(c *Config) { c.MemoryLimits.SealedReads = "lots" }, "memory_limits.sealed_reads"},
		{func(c *Config) { c.DuckDB.SealThreads = -1 }, "duckdb.seal_threads"},
		{func(c *Config) { c.DuckDB.SealThreads = 65 }, "duckdb.seal_threads"},
	}
	for _, tc := range cases {
		c := Defaults()
		tc.mut(c)
		err := c.Validate()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("want an error naming %s, got %v", tc.want, err)
		}
	}
	for _, ok := range []func(*Config){
		func(c *Config) { c.Storage.ActiveRowGroupRows = 6144 },
		func(c *Config) { c.DuckDB.SealThreads = 64 },
		func(c *Config) { c.Storage.ActiveRowGroupRows = 122880 },
		func(c *Config) { c.MemoryLimits.RingBuffer = "0" },
		func(c *Config) { c.MemoryLimits.DuckDB = "128M" },
		func(c *Config) { c.MemoryLimits.RingBuffer = "1024TiB" },
		func(c *Config) { c.MemoryLimits.SealedReads = "64MB" },
		func(c *Config) { c.MemoryLimits.SealedReads = "0" },
		func(c *Config) { c.ExpectedLoad.EventSize = "32MB"; c.ExpectedLoad.EventsPerSecond = 1_000_000 },
	} {
		c := Defaults()
		ok(c)
		if err := c.Validate(); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	}
}

func TestParseDuckDBSize(t *testing.T) {
	for in, want := range map[string]int64{
		"":       0,
		"128MB":  128_000_000,
		"128mb":  128_000_000,
		"128M":   128_000_000,
		"128MiB": 134_217_728,
		"1GB":    1_000_000_000,
		"0.5GB":  500_000_000,
		"64KB":   64_000,
		"2KiB":   2048,
		"1T":     1_000_000_000_000,
		"1TiB":   1 << 40,
		"4096":   4096,
		"100B":   100,
	} {
		got, err := ParseDuckDBSize(in)
		if err != nil || got != want {
			t.Errorf("ParseDuckDBSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	if _, err := ParseDuckDBSize("lots"); err == nil {
		t.Error("ParseDuckDBSize(lots): no error")
	}
}

func TestReloadable_LimitsNotReloadable(t *testing.T) {
	a, b := Defaults(), Defaults()
	b.ExpectedLoad = ExpectedLoad{"4KB", 5000}
	b.MemoryLimits.Seal = "256MB"
	b.Storage = Storage{CheckpointThreshold: "20MB", SealCheckpointThreshold: "40MB", ActiveRowGroupRows: 4096}
	b.DuckDB.SealThreads = 2
	viol := strings.Join(a.Reloadable(b), " ")
	for _, f := range []string{"duckdb.seal_threads", "expected_load.event_size", "expected_load.events_per_second", "memory_limits.seal", "storage.checkpoint_threshold", "storage.seal_checkpoint_threshold", "storage.active_row_group_rows"} {
		if !strings.Contains(viol, f) {
			t.Errorf("%s not reported as non-reloadable: %s", f, viol)
		}
	}
}
