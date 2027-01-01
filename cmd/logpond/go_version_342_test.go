package main

import (
	"os"
	"regexp"
	"testing"
)

// CI takes its Go version from go.mod, and the images name theirs. They
// must be the same, or the tests run with another Go than the one that
// builds Logpond, as they did until #342.
func TestGoVersion_ImagesMatchGoMod(t *testing.T) {
	read := func(path string, re *regexp.Regexp) [][]byte {
		t.Helper()
		b, err := os.ReadFile("../../" + path)
		if err != nil {
			t.Fatal(err)
		}
		m := re.FindSubmatch(b)
		if m == nil {
			t.Fatalf("%s names no Go version", path)
		}
		return m
	}
	want := string(read("go.mod", regexp.MustCompile(`(?m)^go (\d+\.\d+)`))[1])
	image := regexp.MustCompile(`(?m)^(?:FROM |IMAGE=)golang:(\d+\.\d+)`)
	for _, path := range []string{"Dockerfile", "tests/ui/Dockerfile.logpond", "deploy/soak/measure173.sh"} {
		if got := string(read(path, image)[1]); got != want {
			t.Errorf("%s builds with Go %s, go.mod and CI have %s", path, got, want)
		}
	}
}
