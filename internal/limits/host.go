package limits

import (
	"bufio"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// DetectHost returns the memory and CPUs available to this process:
// the container's cgroup limits where there are any, otherwise the
// machine's. Memory is 0 when it can't be found.
func DetectHost() Host {
	h := detectPlatform()
	if n := float64(runtime.NumCPU()); h.CPUs == 0 || n < h.CPUs {
		h.CPUs = n
	}
	return h
}

// cgroupUnlimited: cgroup v1 reports "no limit" as a huge number
// (9223372036854771712 on 4K pages); anything this large is none.
const cgroupUnlimited = int64(1) << 62

// detectLinux reads cgroup v1 and v2 limits and /proc/meminfo under
// root ("/" in production, a fixture tree in tests). CPUs is 0 when no
// cgroup quota is set; DetectHost fills in runtime.NumCPU.
func detectLinux(root string) Host {
	mounts := readMounts(root)
	groups := readCgroups(root)
	var h Host
	h.MemoryBytes = minPositive(cgroupMemory(root, mounts, groups), memTotal(root))
	h.CPUs = cgroupCPUs(root, mounts, groups)
	return h
}

// cgroupMount is one cgroup filesystem from /proc/self/mountinfo.
type cgroupMount struct {
	v2          bool
	controllers []string // v1 only
	root        string   // the mount's root within the hierarchy
	point       string   // where it is mounted
}

func readMounts(root string) []cgroupMount {
	f, err := os.Open(filepath.Join(root, "proc/self/mountinfo"))
	if err != nil {
		return nil
	}
	defer f.Close()
	var out []cgroupMount
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		pre, post, ok := strings.Cut(sc.Text(), " - ")
		if !ok {
			continue
		}
		fields, rest := strings.Fields(pre), strings.Fields(post)
		if len(fields) < 5 || len(rest) < 3 {
			continue
		}
		m := cgroupMount{root: fields[3], point: fields[4]}
		switch rest[0] {
		case "cgroup2":
			m.v2 = true
		case "cgroup":
			m.controllers = strings.Split(rest[2], ",")
		default:
			continue
		}
		out = append(out, m)
	}
	return out
}

// readCgroups maps a controller ("" for v2) to the process's path.
func readCgroups(root string) map[string]string {
	f, err := os.Open(filepath.Join(root, "proc/self/cgroup"))
	if err != nil {
		return nil
	}
	defer f.Close()
	out := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		parts := strings.SplitN(sc.Text(), ":", 3)
		if len(parts) != 3 {
			continue
		}
		if parts[1] == "" {
			out[""] = parts[2]
			continue
		}
		for _, c := range strings.Split(parts[1], ",") {
			out[strings.TrimPrefix(c, "name=")] = parts[2]
		}
	}
	return out
}

// cgroupDirs returns the process's cgroup directory under the mount,
// then each parent up to the mount point, all under root. A path that
// does not exist under the mount (a cgroup namespace) falls back to
// the mount point.
func cgroupDirs(root string, m cgroupMount, procPath string) []string {
	rel := procPath
	if m.root != "/" && strings.HasPrefix(rel, m.root) {
		rel = strings.TrimPrefix(rel, m.root)
	}
	rel = path.Clean("/" + rel)
	dir := path.Join(m.point, rel)
	if _, err := os.Stat(filepath.Join(root, dir)); err != nil {
		dir = m.point
	}
	var out []string
	for {
		out = append(out, filepath.Join(root, dir))
		if dir == m.point || dir == "/" || dir == "." {
			return out
		}
		dir = path.Dir(dir)
		if !strings.HasPrefix(dir, m.point) {
			return out
		}
	}
}

func hasController(m cgroupMount, name string) bool {
	for _, c := range m.controllers {
		if c == name {
			return true
		}
	}
	return false
}

func cgroupMemory(root string, mounts []cgroupMount, groups map[string]string) int64 {
	var best int64
	for _, m := range mounts {
		switch {
		case m.v2:
			p, ok := groups[""]
			if !ok {
				continue
			}
			for _, d := range cgroupDirs(root, m, p) {
				best = minPositive(best, readLimit(filepath.Join(d, "memory.max")))
			}
		case hasController(m, "memory"):
			p, ok := groups["memory"]
			if !ok {
				continue
			}
			dirs := cgroupDirs(root, m, p)
			if n := readStat(filepath.Join(dirs[0], "memory.stat"), "hierarchical_memory_limit"); n > 0 {
				best = minPositive(best, limitOrZero(n))
				continue
			}
			for _, d := range dirs {
				best = minPositive(best, readLimit(filepath.Join(d, "memory.limit_in_bytes")))
			}
		}
	}
	return best
}

func cgroupCPUs(root string, mounts []cgroupMount, groups map[string]string) float64 {
	var best float64
	take := func(quota, period float64) {
		if quota <= 0 || period <= 0 {
			return
		}
		if c := quota / period; best == 0 || c < best {
			best = c
		}
	}
	for _, m := range mounts {
		switch {
		case m.v2:
			p, ok := groups[""]
			if !ok {
				continue
			}
			for _, d := range cgroupDirs(root, m, p) {
				b, err := os.ReadFile(filepath.Join(d, "cpu.max"))
				if err != nil {
					continue
				}
				f := strings.Fields(string(b))
				if len(f) != 2 || f[0] == "max" {
					continue
				}
				q, _ := strconv.ParseFloat(f[0], 64)
				per, _ := strconv.ParseFloat(f[1], 64)
				take(q, per)
			}
		case hasController(m, "cpu"):
			p, ok := groups["cpu"]
			if !ok {
				continue
			}
			for _, d := range cgroupDirs(root, m, p) {
				q := readInt(filepath.Join(d, "cpu.cfs_quota_us"))
				per := readInt(filepath.Join(d, "cpu.cfs_period_us"))
				take(float64(q), float64(per))
			}
		}
	}
	return best
}

// readLimit reads a cgroup memory limit file; "max", unlimited values
// and missing files are 0.
func readLimit(p string) int64 {
	b, err := os.ReadFile(p)
	if err != nil {
		return 0
	}
	s := strings.TrimSpace(string(b))
	if s == "max" {
		return 0
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0
	}
	return limitOrZero(n)
}

func limitOrZero(n int64) int64 {
	if n <= 0 || n >= cgroupUnlimited {
		return 0
	}
	return n
}

func readInt(p string) int64 {
	b, err := os.ReadFile(p)
	if err != nil {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// readStat reads one "key value" line of a cgroup stat file.
func readStat(p, key string) int64 {
	b, err := os.ReadFile(p)
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		k, v, ok := strings.Cut(line, " ")
		if ok && k == key {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err == nil {
				return n
			}
		}
	}
	return 0
}

// memTotal reads MemTotal from /proc/meminfo, in bytes.
func memTotal(root string) int64 {
	b, err := os.ReadFile(filepath.Join(root, "proc/meminfo"))
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		f := strings.Fields(line)
		if len(f) < 2 {
			return 0
		}
		n, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			return 0
		}
		return n * 1024
	}
	return 0
}

func minPositive(a, b int64) int64 {
	switch {
	case a <= 0:
		return b
	case b <= 0:
		return a
	default:
		return min(a, b)
	}
}
