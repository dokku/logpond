package rehydration

import (
	"errors"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/config"
)

func codeOf(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

func TestMaxTTLDaysMatchesConfig(t *testing.T) {
	if MaxTTLDays != config.MaxRehydrationTTLDays {
		t.Fatalf("MaxTTLDays = %d", MaxTTLDays)
	}
}

func TestDefaultDays(t *testing.T) {
	for in, want := range map[int]int{0: 7, -1: 7, 7: 7, 14: 14} {
		if got := DefaultDays(in); got != want {
			t.Errorf("DefaultDays(%d) = %d, want %d", in, got, want)
		}
	}
}

func TestParseKeep(t *testing.T) {
	cases := []struct {
		days    int
		pers    bool
		want    Keep
		errCode string
	}{
		{0, false, Keep{Days: 14}, ""},
		{1, false, Keep{Days: 1}, ""},
		{365, false, Keep{Days: 365}, ""},
		{366, false, Keep{}, CodeInvalidTTLDays},
		{-1, false, Keep{}, CodeInvalidTTLDays},
		{0, true, Keep{Persistent: true}, ""},
		{7, true, Keep{}, CodeBadRequest},
	}
	for _, c := range cases {
		got, err := ParseKeep(c.days, c.pers, 14)
		if codeOf(err) != c.errCode || (c.errCode == "" && got != c.want) {
			t.Errorf("ParseKeep(%d, %v) = %+v, %v", c.days, c.pers, got, err)
		}
	}
}

func TestParseKeepForm(t *testing.T) {
	cases := map[string]struct {
		want Keep
		code string
	}{
		"":           {Keep{Days: 7}, ""},
		"1":          {Keep{Days: 1}, ""},
		"30":         {Keep{Days: 30}, ""},
		"365":        {Keep{Days: 365}, ""},
		"persistent": {Keep{Persistent: true}, ""},
		"366":        {Keep{}, CodeInvalidTTLDays},
		"0":          {Keep{}, CodeInvalidTTLDays},
		"-1":         {Keep{}, CodeInvalidTTLDays},
		"abc":        {Keep{}, CodeBadRequest},
	}
	for in, c := range cases {
		got, err := ParseKeepForm(in, 0)
		if codeOf(err) != c.code || (c.code == "" && got != c.want) {
			t.Errorf("ParseKeepForm(%q) = %+v, %v", in, got, err)
		}
	}
}

func values(ps []Preset) []string {
	out := []string{}
	for _, p := range ps {
		v := p.Value
		if p.Default {
			v += "*"
		}
		out = append(out, v)
	}
	return out
}

func TestPresets(t *testing.T) {
	cases := map[int][]string{
		7:   {"1", "7*", "30", "persistent"},
		0:   {"1", "7*", "30", "persistent"},
		1:   {"1*", "7", "30", "persistent"},
		14:  {"1", "7", "14*", "30", "persistent"},
		90:  {"1", "7", "30", "90*", "persistent"},
		365: {"1", "7", "30", "365*", "persistent"},
	}
	for def, want := range cases {
		got := values(Presets(def))
		if len(got) != len(want) {
			t.Fatalf("Presets(%d) = %v, want %v", def, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("Presets(%d) = %v, want %v", def, got, want)
			}
		}
	}
}

func TestExtendedLimit(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	future := now.Add(3 * Day)
	got, err := ExtendedLimit(future, now, 7)
	if err != nil || !got.Equal(future.Add(7*Day)) {
		t.Fatalf("adds to the current limit: %v %v", got, err)
	}
	past := now.Add(-time.Hour)
	got, err = ExtendedLimit(past, now, 1)
	if err != nil || !got.Equal(now.Add(Day)) {
		t.Fatalf("expired extends from now: %v %v", got, err)
	}
	if _, err := ExtendedLimit(now.Add(360*Day), now, 7); codeOf(err) != CodeInvalidTTLDays {
		t.Fatalf("past the cap: %v", err)
	}
	if _, err := ExtendedLimit(now.Add(358*Day), now, 7); err != nil {
		t.Fatalf("exactly at the cap is allowed: %v", err)
	}
	for _, d := range []int{0, 366} {
		if _, err := ExtendedLimit(future, now, d); codeOf(err) != CodeInvalidTTLDays {
			t.Fatalf("days %d: %v", d, err)
		}
	}
}

func TestKeepEvictAt(t *testing.T) {
	now := time.Now()
	if (Keep{Persistent: true}).EvictAt(now) != nil {
		t.Fatal("persistent has no limit")
	}
	if got := (Keep{Days: 2}).EvictAt(now); got == nil || !got.Equal(now.Add(2*Day)) {
		t.Fatalf("EvictAt = %v", got)
	}
}
