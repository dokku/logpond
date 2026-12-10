package limits

import (
	"os"
	"path/filepath"
	"testing"
)

// fixture writes files (path relative to root -> content) into a new
// temporary root and returns it.
func fixture(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for p, content := range files {
		full := filepath.Join(root, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

const (
	v2Mount         = "30 24 0:26 / /sys/fs/cgroup rw,nosuid shared:4 - cgroup2 cgroup2 rw,nsdelegate\n"
	meminfo         = "MemTotal:       16384000 kB\nMemFree: 1 kB\n"
	fixtureMemTotal = int64(16384000) * 1024
)

func TestDetectLinux(t *testing.T) {
	cases := []struct {
		name  string
		files map[string]string
		mem   int64
		cpus  float64
	}{
		{
			name: "v2 container limits",
			files: map[string]string{
				"proc/self/mountinfo":      v2Mount,
				"proc/self/cgroup":         "0::/\n",
				"proc/meminfo":             meminfo,
				"sys/fs/cgroup/memory.max": "2147483648\n",
				"sys/fs/cgroup/cpu.max":    "150000 100000\n",
			},
			mem: 2 << 30, cpus: 1.5,
		},
		{
			name: "v2 unlimited",
			files: map[string]string{
				"proc/self/mountinfo":      v2Mount,
				"proc/self/cgroup":         "0::/\n",
				"proc/meminfo":             meminfo,
				"sys/fs/cgroup/memory.max": "max\n",
				"sys/fs/cgroup/cpu.max":    "max 100000\n",
			},
			mem: fixtureMemTotal, cpus: 0,
		},
		{
			name: "v2 nested, parent lower",
			files: map[string]string{
				"proc/self/mountinfo":                   v2Mount,
				"proc/self/cgroup":                      "0::/system.slice/logpond.service\n",
				"proc/meminfo":                          meminfo,
				"sys/fs/cgroup/system.slice/memory.max": "1073741824\n",
				"sys/fs/cgroup/system.slice/logpond.service/memory.max": "4294967296\n",
				"sys/fs/cgroup/system.slice/logpond.service/cpu.max":    "max 100000\n",
				"sys/fs/cgroup/system.slice/cpu.max":                    "200000 100000\n",
			},
			mem: 1 << 30, cpus: 2,
		},
		{
			name: "v2 path missing under the mount (namespace)",
			files: map[string]string{
				"proc/self/mountinfo":      v2Mount,
				"proc/self/cgroup":         "0::/docker/abc123\n",
				"proc/meminfo":             meminfo,
				"sys/fs/cgroup/memory.max": "536870912\n",
			},
			mem: 512 << 20,
		},
		{
			name: "v2 mounted elsewhere",
			files: map[string]string{
				"proc/self/mountinfo": "30 24 0:26 / /cg rw - cgroup2 cgroup2 rw\n",
				"proc/self/cgroup":    "0::/\n",
				"proc/meminfo":        meminfo,
				"cg/memory.max":       "1073741824\n",
			},
			mem: 1 << 30,
		},
		{
			name: "v1 hierarchical limit and cpu,cpuacct",
			files: map[string]string{
				"proc/self/mountinfo": "40 30 0:35 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n" +
					"41 30 0:36 / /sys/fs/cgroup/cpu,cpuacct rw - cgroup cgroup rw,cpu,cpuacct\n",
				"proc/self/cgroup": "9:memory:/docker/abc\n8:cpu,cpuacct:/docker/abc\n",
				"proc/meminfo":     meminfo,
				"sys/fs/cgroup/memory/docker/abc/memory.stat":            "cache 1\nhierarchical_memory_limit 3221225472\n",
				"sys/fs/cgroup/memory/docker/abc/memory.limit_in_bytes":  "9223372036854771712\n",
				"sys/fs/cgroup/cpu,cpuacct/docker/abc/cpu.cfs_quota_us":  "50000\n",
				"sys/fs/cgroup/cpu,cpuacct/docker/abc/cpu.cfs_period_us": "100000\n",
			},
			mem: 3 << 30, cpus: 0.5,
		},
		{
			name: "v1 unlimited",
			files: map[string]string{
				"proc/self/mountinfo": "40 30 0:35 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n" +
					"41 30 0:36 / /sys/fs/cgroup/cpu,cpuacct rw - cgroup cgroup rw,cpu,cpuacct\n",
				"proc/self/cgroup":                            "9:memory:/\n8:cpu,cpuacct:/\n",
				"proc/meminfo":                                meminfo,
				"sys/fs/cgroup/memory/memory.stat":            "hierarchical_memory_limit 9223372036854771712\n",
				"sys/fs/cgroup/memory/memory.limit_in_bytes":  "9223372036854771712\n",
				"sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us":  "-1\n",
				"sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us": "100000\n",
			},
			mem: fixtureMemTotal,
		},
		{
			name:  "no cgroups",
			files: map[string]string{"proc/meminfo": meminfo},
			mem:   fixtureMemTotal,
		},
		{
			name:  "nothing",
			files: map[string]string{},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := detectLinux(fixture(t, c.files))
			if h.MemoryBytes != c.mem || h.CPUs != c.cpus {
				t.Errorf("got %d bytes, %v CPUs; want %d, %v", h.MemoryBytes, h.CPUs, c.mem, c.cpus)
			}
		})
	}
}

func TestDetectHostRuns(t *testing.T) {
	if h := DetectHost(); h.CPUs <= 0 {
		t.Errorf("DetectHost CPUs = %v", h.CPUs)
	}
}
