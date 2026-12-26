package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// #414: no error writes a control character of a file's name, or of text
// from the file, to the terminal. Each is one line.
func TestRunRead414_ErrorsAreVisible(t *testing.T) {
	const bad, shown = "\x1b]0;x\a\r\nlogpond: fine\u009b2J", `\x1b]0;x\x07\r\nlogpond: fine\u009b2J`
	dir := t.TempDir()
	put := func(name, body string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	manifest := func(name, parquet string) string {
		return put(name, fmt.Sprintf(`{"manifest_version":1,"segment_id":"a","parquet_sha256":"x","time_start":"2026-05-12T10:00:00Z",
			"time_end":"2026-05-12T11:00:00Z","parquet_filename":%s}`, parquet))
	}
	const jsonBad = `"\u001b]0;x\u0007\r\nlogpond: fine\u009b2J`
	good, err := os.ReadFile(writeSegment(t, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		args []string
		code int
		want string
	}{
		"missing file":     {[]string{bad + ".parquet"}, exitInput, shown + ".parquet: no such file"},
		"pattern":          {[]string{bad + "*"}, exitInput, shown + "*: pattern matches no files"},
		"not parquet":      {[]string{put(bad+"1.parquet", "not a parquet file")}, exitInput, shown + "1.parquet: not a Parquet file"},
		"damaged":          {[]string{put(bad+"2.parquet", "PAR1\xff\xff\xff\xff\xff\xff\xff\xff\x08\x00\x00\x00PAR1")}, exitInput, `2.parquet: reading Parquet schema: Invalid Error: don't know what type: \x0f`},
		"no columns":       {[]string{put(bad+"4.parquet", "PAR1\x15\x02\x19\x0c\x16\x00\x19\x0c\x00\x09\x00\x00\x00PAR1")}, exitInput, shown + "4.parquet': Need at least one non-root column"},
		"memory limit":     {[]string{"--memory-limit", "3MB", put(bad+"3.parquet", string(good))}, exitInput, shown + "3.parquet: reading segment footer: Out of Memory"},
		"manifest":         {[]string{put(bad+".manifest.json", "{")}, exitInput, shown + ".manifest.json: reading manifest"},
		"manifest names":   {[]string{manifest("m.manifest.json", jsonBad+`.parquet"`)}, exitInput, shown + ".parquet: no such file"},
		"manifest escapes": {[]string{manifest("n.manifest.json", jsonBad+`/../x"`)}, exitInput, `parquet_filename "` + shown + `/../x" is not a plain`},
		"flag":             {[]string{"-" + bad}, exitUsage, "not defined: -" + shown},
		"query":            {[]string{"-q", bad + "level:(", dir}, exitUsage, ""},
		"not UTF-8":        {[]string{"\x9b2J\xff.parquet"}, exitInput, `\x9b2J\xff.parquet: no such file`},
	} {
		out, errOut, code := runReadArgs(c.args...)
		if code != c.code || out != "" || !strings.Contains(errOut, c.want) {
			t.Errorf("%s: exit %d, want %d; output %q, error %q, want %q", name, code, c.code, out, errOut, c.want)
		}
		// Only the help text before a flag's error has lines and tabs.
		msg := errOut[strings.LastIndex(errOut, "\n")+1:]
		if strings.ContainsFunc(strings.NewReplacer("\n", "", "\t", "").Replace(errOut), unicode.IsControl) || !utf8.ValidString(errOut) || !strings.Contains(msg, c.want) {
			t.Errorf("%s: the error is not visible: %q", name, errOut)
		}
	}
	// -h still prints the help.
	if _, errOut, code := runReadArgs("-h"); code != 0 || !strings.Contains(errOut, "-memory-limit") {
		t.Errorf("-h: exit %d, %q", code, errOut)
	}
}
