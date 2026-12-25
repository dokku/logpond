package retention

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dokku/logpond/internal/catalog"
)

// #158: the retention policy merged from config and the values stored
// from the Admin page, its preview and its confirmation degrees.

var mgrNow = time.Date(2026, 12, 25, 9, 12, 40, 0, time.UTC)

const mb = int64(1) << 20

func sp(s string) *string { return &s }

// newManager builds a manager on c with a fixed clock.
func newManager(t *testing.T, c *catalog.Catalog, cfg ConfigLayer, backendActive bool) (*Manager, *Evaluator) {
	t.Helper()
	m, e, err := BuildManager(context.Background(), ManagerOptions{Catalog: c, Config: cfg},
		Options{BackendActive: backendActive, Now: fixedNow(mgrNow), Logger: silentLogger()})
	if err != nil {
		t.Fatalf("BuildManager: %v", err)
	}
	return m, e
}

// seedOld inserts n sealed segments of size bytes each, one a day,
// oldest first ("d<n>" is n days old), all sealed long ago. With
// archived they are archived segments still on local disk.
func seedOld(t *testing.T, c *catalog.Catalog, n int, size int64, archived bool) {
	t.Helper()
	for i := n; i >= 1; i-- {
		start := mgrNow.Add(time.Duration(-i) * 24 * time.Hour)
		o := segOpts{localPath: "/tmp/x", sizeBytes: size, hasArchive: archived}
		if archived {
			// An archived segment whose local file is still on disk.
			o.state = catalog.StateArchived
		}
		insertSegment(t, c, fmt.Sprintf("d%02d", i), start, o)
	}
}

func TestValidateValue158(t *testing.T) {
	cases := []struct {
		field, value string
		want         string // "" is valid, else a part of the message
	}{
		{FieldMaxAge, "1h", ""},
		{FieldMaxAge, "30d", ""},
		{FieldMaxAge, "3650d", ""},
		{FieldMaxAge, "87600h", ""},
		{FieldMaxAge, "3651d", "at most 3650 days"},
		{FieldMaxAge, "87601h", "at most 3650 days"},
		{FieldMaxAge, "1234567d", "at most 3650 days"},
		{FieldMaxAge, "0h", "at least 1 hour"},
		// The other field's unit is a grammar error whatever the digits.
		{FieldMaxAge, "1234567GB", "whole number of hours or days"},
		{FieldMaxAge, "0GB", "whole number of hours or days"},
		{FieldMaxSize, "1234567d", "whole number of MB or GB"},
		{FieldMaxSize, "0h", "whole number of MB or GB"},
		{FieldMaxAge, "0d", "at least 1 hour"},
		{FieldMaxAge, "00d", "whole number"},
		{FieldMaxAge, "0000000d", "whole number"},
		{FieldMaxAge, "07d", "whole number"},
		{FieldMaxAge, "-1d", "whole number"},
		{FieldMaxAge, "1.5d", "whole number"},
		{FieldMaxAge, "30D", "whole number"},
		{FieldMaxAge, "90m", "whole number"},
		{FieldMaxAge, "", "whole number"},
		{FieldMaxSize, "100MB", ""},
		{FieldMaxSize, "20GB", ""},
		{FieldMaxSize, "999999GB", ""},
		{FieldMaxSize, "99MB", "at least 100MB"},
		{FieldMaxSize, "1000000GB", "at most 999999GB"},
		{FieldMaxSize, "20gb", "whole number"},
		{FieldMaxSize, "1.5GB", "whole number"},
		{FieldMaxSize, "20GiB", "whole number"},
		{FieldMaxSize, "0GB", "at least 100MB"},
		{FieldArchiveBeforeDelete, "true", ""},
		{FieldArchiveBeforeDelete, "false", ""},
		{FieldArchiveBeforeDelete, "yes", "true or false"},
		{FieldArchiveBeforeDelete, "True", "true or false"},
		{"evaluation_interval", "5m", "Unknown retention field"},
	}
	for _, tc := range cases {
		err := ValidateValue(tc.field, tc.value)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s=%q: unexpected error %v", tc.field, tc.value, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s=%q: error = %v, want it to contain %q", tc.field, tc.value, err, tc.want)
		}
		var inv *InvalidValueError
		if err != nil && (!errors.As(err, &inv) || inv.Field != tc.field) {
			t.Errorf("%s=%q: error %v is not an InvalidValueError for the field", tc.field, tc.value, err)
		}
	}
	if err := ValidateValue(FieldMaxAge, "0h"); err == nil {
		t.Fatal("0h accepted")
	}
	// The floor has its own message.
	if err := ValidateValue(FieldMaxSize, "99MB"); err == nil || !strings.Contains(err.Error(), "at least 100MB") {
		t.Errorf("99MB: %v", err)
	}
}

func TestMerge158(t *testing.T) {
	rows := func(age, size, abd *string) map[string]stored {
		return map[string]stored{FieldMaxAge: {value: age}, FieldMaxSize: {value: size}, FieldArchiveBeforeDelete: {value: abd}}
	}
	cases := []struct {
		name string
		cfg  ConfigLayer
		rows map[string]stored
		want [3]string // "value/source/ignored" per field
		pol  Policy
		none bool
	}{
		{
			name: "defaults", rows: rows(nil, nil, nil),
			want: [3]string{"/default/false", "/default/false", "true/default/false"},
			pol:  Policy{ArchiveBeforeDelete: true}, none: true,
		},
		{
			name: "ui values", rows: rows(sp("14d"), sp("20GB"), sp("false")),
			want: [3]string{"14d/ui/false", "20GB/ui/false", "false/ui/false"},
			pol:  Policy{MaxAge: 14 * 24 * time.Hour, MaxSize: 20 << 30},
		},
		{
			name: "config wins per field",
			cfg:  ConfigLayer{MaxSize: "1.5GiB", MaxSizeSource: SourceEnv, ArchiveBeforeDelete: true, ArchiveBeforeDeleteSource: SourceFile},
			rows: rows(sp("14d"), sp("35GB"), sp("false")),
			want: [3]string{"14d/ui/false", "1.5GiB/env/true", "true/file/true"},
			pol:  Policy{MaxAge: 14 * 24 * time.Hour, MaxSize: 3 << 29, ArchiveBeforeDelete: true},
		},
		{
			name: "config false with no ui value",
			cfg:  ConfigLayer{MaxAge: "36h30m", MaxAgeSource: SourceFile, ArchiveBeforeDelete: false, ArchiveBeforeDeleteSource: SourceEnv},
			rows: rows(nil, nil, nil),
			want: [3]string{"36h30m/file/false", "/default/false", "false/env/false"},
			pol:  Policy{MaxAge: 36*time.Hour + 30*time.Minute},
		},
		{
			// A layer value with no source is not "set in config".
			name: "unsourced config values are ignored by the merge",
			cfg:  ConfigLayer{MaxAge: "7d", ArchiveBeforeDelete: false},
			rows: rows(nil, nil, nil),
			want: [3]string{"/default/false", "/default/false", "true/default/false"},
			pol:  Policy{ArchiveBeforeDelete: true}, none: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.cfg.Interval = 5 * time.Minute
			st := merge(tc.cfg, tc.rows)
			for i, field := range Fields {
				f := st.view.Field(field)
				got := fmt.Sprintf("%s/%s/%v", f.Value, f.Source, f.Ignored)
				if got != tc.want[i] {
					t.Errorf("%s = %s, want %s", field, got, tc.want[i])
				}
				if (f.Source == SourceEnv) != (f.EnvVar != "") {
					t.Errorf("%s: EnvVar = %q with source %s", field, f.EnvVar, f.Source)
				}
			}
			tc.pol.Interval = 5 * time.Minute
			if st.policy != tc.pol {
				t.Errorf("policy = %+v, want %+v", st.policy, tc.pol)
			}
			if st.view.NoLimit != tc.none {
				t.Errorf("NoLimit = %v, want %v", st.view.NoLimit, tc.none)
			}
		})
	}
	a := merge(ConfigLayer{}, rows(sp("14d"), nil, nil)).view.Base
	b := merge(ConfigLayer{}, rows(sp("15d"), nil, nil)).view.Base
	c := merge(ConfigLayer{MaxAge: "14d", MaxAgeSource: SourceFile}, rows(nil, nil, nil)).view.Base
	if a == b || a == c || a == "" {
		t.Errorf("bases should differ by value and by source: %q %q %q", a, b, c)
	}
}

func TestBuildManager158_StoredRows(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	str := func(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }
	at := mgrNow.Add(-48 * time.Hour)
	if _, err := c.SetRetentionSettings(ctx, []catalog.RetentionSetting{
		{Field: FieldMaxAge, Value: str("14d"), UpdatedAt: at, UpdatedBy: "alice"},
		{Field: FieldMaxSize, Value: str("99999999999GB"), UpdatedAt: at.Add(-time.Hour), UpdatedBy: "bob"},
	}); err != nil {
		t.Fatal(err)
	}
	m, e := newManager(t, c, ConfigLayer{Interval: time.Minute}, true)
	v := m.View()
	if f := v.Field(FieldMaxAge); f.Value != "14d" || f.Source != SourceUI {
		t.Errorf("max_age = %+v", f)
	}
	// The invalid stored value reads as absent, with a warning.
	if f := v.Field(FieldMaxSize); f.Value != "" || f.UIValue != nil || f.Source != SourceDefault {
		t.Errorf("max_size = %+v, want absent", f)
	}
	if v.ChangedBy != "alice" || !v.ChangedAt.Equal(at) {
		t.Errorf("changed by %q at %v", v.ChangedBy, v.ChangedAt)
	}
	info, warns := m.StartupLines()
	if !strings.Contains(info, "max_age=14d (ui)") || !strings.Contains(info, "max_size=no limit (default)") {
		t.Errorf("info = %q", info)
	}
	if len(warns) != 1 || !strings.Contains(warns[0], "ignoring the stored max_size value") {
		t.Errorf("warnings = %q", warns)
	}
	// The evaluator starts with the merged policy and no pending wake,
	// so the first pass is timed from the loop's start.
	if p := e.Policy(); p.MaxAge != 14*24*time.Hour || p.Interval != time.Minute || !p.ArchiveBeforeDelete {
		t.Errorf("evaluator policy = %+v", p)
	}
	if len(e.wake) != 0 {
		t.Error("BuildManager left a wake for RunLoop")
	}
}

func TestStartupLines158_IgnoredAndNoLimit(t *testing.T) {
	c := openCatalog(t)
	m, _ := newManager(t, c, ConfigLayer{}, true)
	if _, warns := m.StartupLines(); len(warns) != 1 || warns[0] != NoLimitWarning {
		t.Errorf("warnings = %q, want the no-limit warning", warns)
	}
	// With no backend, or with a limit, there is nothing to warn about.
	c2 := openCatalog(t)
	m2, _ := newManager(t, c2, ConfigLayer{}, false)
	if _, warns := m2.StartupLines(); len(warns) != 0 {
		t.Errorf("no backend: warnings = %q", warns)
	}
	if _, _, err := apply158(m, context.Background(), Change{FieldMaxSize: sp("35GB")}, true, Reviewed{}, "alice"); err != nil {
		t.Fatal(err)
	}
	m.SetConfig(ConfigLayer{MaxSize: "20GB", MaxSizeSource: SourceEnv})
	_, warns := m.StartupLines()
	if len(warns) != 1 || !strings.Contains(warns[0], "retention.max_size is set in config; the value 35GB set from the Admin page is ignored") {
		t.Errorf("warnings = %q", warns)
	}
}

func TestSetConfigAndDescribe158(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	m, e := newManager(t, c, ConfigLayer{MaxAge: "30d", MaxAgeSource: SourceFile}, true)
	// A stored value for a field config sets can't be written...
	_, _, err := apply158(m, ctx, Change{FieldMaxAge: sp("1d")}, true, Reviewed{}, "alice")
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Field != FieldMaxAge || conflict.Source != SourceFile {
		t.Fatalf("err = %v, want a conflict on max_age", err)
	}
	// ...so store it while config leaves the field alone.
	m.SetConfig(ConfigLayer{})
	if _, _, err := apply158(m, ctx, Change{FieldMaxAge: sp("1d"), FieldArchiveBeforeDelete: sp("false")}, true, Reviewed{}, "alice"); err != nil {
		t.Fatal(err)
	}

	withAge := ConfigLayer{MaxAge: "30d", MaxAgeSource: SourceFile, ArchiveBeforeDelete: true, ArchiveBeforeDeleteSource: SourceFile}
	before := m.View()
	lines := m.Describe(withAge)
	want := []string{
		"retention.max_age is now set in config; the value set from the Admin page is ignored",
		"retention.archive_before_delete is now set in config; the value set from the Admin page is ignored",
	}
	if strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Errorf("Describe = %q, want %q", lines, want)
	}
	if m.View().Base != before.Base {
		t.Error("Describe changed the view")
	}

	m.SetConfig(withAge)
	if f := m.View().Field(FieldMaxAge); f.Value != "30d" || !f.Ignored || *f.UIValue != "1d" {
		t.Errorf("after config sets it: %+v", f)
	}
	if p := e.Policy(); p.MaxAge != 30*24*time.Hour || !p.ArchiveBeforeDelete {
		t.Errorf("evaluator policy = %+v", p)
	}

	// Config drops the keys: the stored values apply again, and the
	// reload says so before it happens.
	lines = m.Describe(ConfigLayer{})
	want = []string{
		"retention.max_age is no longer set in config; the value 1d set from the Admin page applies from the next pass",
		"retention.archive_before_delete is no longer set in config; the value false set from the Admin page applies from the next pass",
	}
	if strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Errorf("Describe = %q, want %q", lines, want)
	}
	m.SetConfig(ConfigLayer{})
	if p := e.Policy(); p.MaxAge != 24*time.Hour || p.ArchiveBeforeDelete {
		t.Errorf("evaluator policy = %+v", p)
	}

	// A reload that leaves no limit anywhere warns once.
	c2 := openCatalog(t)
	m2, _ := newManager(t, c2, ConfigLayer{MaxAge: "7d", MaxAgeSource: SourceFile}, true)
	if lines := m2.Describe(ConfigLayer{}); len(lines) != 1 || lines[0] != NoLimitWarning {
		t.Errorf("Describe = %q, want the no-limit warning", lines)
	}
	if lines := m2.Describe(ConfigLayer{MaxAge: "7d", MaxAgeSource: SourceFile}); len(lines) != 0 {
		t.Errorf("Describe of the same layer = %q", lines)
	}
}

func TestApply158_ConflictRemoveAndChangedBy(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	m, _ := newManager(t, c, ConfigLayer{}, false)
	if _, v, err := apply158(m, ctx, Change{FieldMaxSize: sp("35GB")}, false, Reviewed{}, "alice"); err != nil || v.ChangedBy != "alice" || !v.ChangedAt.Equal(mgrNow) {
		t.Fatalf("save: view=%+v err=%v", v, err)
	}
	// The same value again changes nothing, so who and when stay.
	if _, v, err := apply158(m, ctx, Change{FieldMaxSize: sp("35GB")}, false, Reviewed{}, "bob"); err != nil || v.ChangedBy != "alice" {
		t.Fatalf("no-op: changed by %q err=%v", v.ChangedBy, err)
	}
	m.SetConfig(ConfigLayer{MaxSize: "20GB", MaxSizeSource: SourceEnv})

	var conflict *ConflictError
	if _, _, err := apply158(m, ctx, Change{FieldMaxSize: sp("40GB")}, true, Reviewed{}, "bob"); !errors.As(err, &conflict) || conflict.EnvVar != "LOGPOND_RETENTION_MAX_SIZE" {
		t.Fatalf("err = %v, want an env conflict", err)
	}
	// Removing the ignored value is allowed, and changes nothing that
	// applies.
	p, v, err := apply158(m, ctx, Change{FieldMaxSize: nil}, false, Reviewed{}, "bob")
	if err != nil {
		t.Fatal(err)
	}
	if p.Confirmation != ConfirmNone || len(p.Changes) != 1 || p.Changes[0].Effective || *p.Changes[0].UIFrom != "35GB" || p.Changes[0].UITo != nil {
		t.Errorf("preview = %+v", p)
	}
	if f := v.Field(FieldMaxSize); f.UIValue != nil || f.Ignored || f.Value != "20GB" || v.ChangedBy != "bob" {
		t.Errorf("view = %+v", v)
	}
	rows, _ := c.ListRetentionSettings(ctx)
	if len(rows) != 1 || rows[0].Value.Valid || rows[0].UpdatedBy != "bob" {
		t.Errorf("rows = %+v", rows)
	}
	if _, _, err := apply158(m, ctx, Change{"evaluation_interval": sp("1m")}, true, Reviewed{}, "bob"); err == nil {
		t.Error("an unknown field was accepted")
	}
}

func TestPreview158_Degrees(t *testing.T) {
	ctx := context.Background()
	day := 24 * time.Hour

	t.Run("raising a limit is none", func(t *testing.T) {
		c := openCatalog(t)
		seedOld(t, c, 10, 60*mb, false)
		m, _ := newManager(t, c, ConfigLayer{}, false)
		p, err := m.Preview(ctx, Change{FieldMaxAge: sp("30d")})
		if err != nil || p.Confirmation != ConfirmNone || p.Totals.Segments != 0 {
			t.Fatalf("preview = %+v err=%v", p, err)
		}
		if p.OldestLocalBefore == nil || !p.OldestLocalBefore.Equal(mgrNow.Add(-10*day)) || !p.OldestLocalAfter.Equal(*p.OldestLocalBefore) {
			t.Errorf("oldest = %v -> %v", p.OldestLocalBefore, p.OldestLocalAfter)
		}
	})

	t.Run("no backend deletes for good", func(t *testing.T) {
		c := openCatalog(t)
		seedOld(t, c, 10, 60*mb, false)
		m, _ := newManager(t, c, ConfigLayer{}, false)
		p, err := m.Preview(ctx, Change{FieldMaxAge: sp("7d")})
		if err != nil {
			t.Fatal(err)
		}
		// d10, d09, d08 ended more than 7 days ago; d07 ended 6d23h ago.
		if p.Confirmation != ConfirmAcknowledge || p.Totals.Segments != 3 || p.Totals.NoArchiveCopy.Segments != 3 || p.Totals.Bytes != 180*mb || p.Added.Segments != 3 {
			t.Errorf("preview = %+v", p)
		}
		if len(p.Actions) != 3 || p.Actions[0].SegmentID != "d10" || p.Evaluated != 10 {
			t.Errorf("actions = %+v", p.Actions)
		}
		if !p.OldestLocalAfter.Equal(mgrNow.Add(-7 * day)) {
			t.Errorf("oldest after = %v", p.OldestLocalAfter)
		}
		if len(p.Changes) != 1 || p.Changes[0] != (FieldChange{Field: FieldMaxAge, From: "", To: "7d", Effective: true, UITo: p.Changes[0].UITo}) {
			t.Errorf("changes = %+v", p.Changes)
		}
	})

	t.Run("archived first is confirm", func(t *testing.T) {
		c := openCatalog(t)
		seedOld(t, c, 10, 60*mb, false)
		m, _ := newManager(t, c, ConfigLayer{}, true)
		p, _ := m.Preview(ctx, Change{FieldMaxAge: sp("7d")})
		if p.Confirmation != ConfirmConfirm || p.Totals.ArchivedFirst.Segments != 3 || p.Totals.NoArchiveCopy.Segments != 0 {
			t.Errorf("preview = %+v", p)
		}
	})

	t.Run("already archived is confirm", func(t *testing.T) {
		c := openCatalog(t)
		seedOld(t, c, 10, 60*mb, true)
		m, _ := newManager(t, c, ConfigLayer{}, false)
		p, _ := m.Preview(ctx, Change{FieldMaxAge: sp("7d")})
		if p.Confirmation != ConfirmConfirm || p.Totals.AlreadyArchived.Segments != 3 {
			t.Errorf("preview = %+v", p)
		}
	})

	t.Run("already planned actions don't count", func(t *testing.T) {
		c := openCatalog(t)
		seedOld(t, c, 10, 60*mb, false)
		m, _ := newManager(t, c, ConfigLayer{MaxAge: "7d", MaxAgeSource: SourceFile}, false)
		// The current policy already removes d10-d08. A size limit the
		// data is under adds nothing.
		p, _ := m.Preview(ctx, Change{FieldMaxSize: sp("900MB")})
		if p.Confirmation != ConfirmNone || p.Totals.Segments != 3 || p.AlreadyPlanned != 3 || p.Added.Segments != 0 {
			t.Errorf("preview = %+v", p)
		}
		// One that takes two more counts only those two.
		p, _ = m.Preview(ctx, Change{FieldMaxSize: sp("300MB")})
		if p.Confirmation != ConfirmAcknowledge || p.Totals.Segments != 5 || p.AlreadyPlanned != 3 || p.Added.Segments != 2 || p.Added.NoArchiveCopy.Bytes != 120*mb {
			t.Errorf("preview = %+v", p)
		}
	})

	t.Run("archive off with a backend", func(t *testing.T) {
		c := openCatalog(t)
		seedOld(t, c, 10, 60*mb, false)
		m, _ := newManager(t, c, ConfigLayer{MaxAge: "7d", MaxAgeSource: SourceFile}, true)
		p, _ := m.Preview(ctx, Change{FieldArchiveBeforeDelete: sp("false")})
		// The three planned segments turn from archive_then_delete into
		// delete, which is worse, so they count as added.
		if p.Confirmation != ConfirmAcknowledge || p.Added.NoArchiveCopy.Segments != 3 || p.AlreadyPlanned != 0 {
			t.Errorf("preview = %+v", p)
		}
		// With nothing planned it is still acknowledge: later passes
		// delete without archiving.
		c2 := openCatalog(t)
		m2, _ := newManager(t, c2, ConfigLayer{}, true)
		p, _ = m2.Preview(ctx, Change{FieldArchiveBeforeDelete: sp("false")})
		if p.Confirmation != ConfirmAcknowledge || p.Totals.Segments != 0 {
			t.Errorf("empty catalog: preview = %+v", p)
		}
		// Turning it on is never a risk.
		if _, _, err := apply158(m2, ctx, Change{FieldArchiveBeforeDelete: sp("false")}, true, Reviewed{}, "a"); err != nil {
			t.Fatal(err)
		}
		p, _ = m2.Preview(ctx, Change{FieldArchiveBeforeDelete: sp("true")})
		if p.Confirmation != ConfirmNone {
			t.Errorf("turning archiving on: %s", p.Confirmation)
		}
	})

	t.Run("archive off with no backend is none", func(t *testing.T) {
		c := openCatalog(t)
		seedOld(t, c, 10, 60*mb, false)
		m, _ := newManager(t, c, ConfigLayer{MaxAge: "7d", MaxAgeSource: SourceFile}, false)
		p, _ := m.Preview(ctx, Change{FieldArchiveBeforeDelete: sp("false")})
		if p.Confirmation != ConfirmNone || p.AlreadyPlanned != 3 || p.Added.Segments != 0 {
			t.Errorf("preview = %+v", p)
		}
	})

	t.Run("rehydrated segments are exempt from max_age", func(t *testing.T) {
		c := openCatalog(t)
		insertSegment(t, c, "r1", mgrNow.Add(-20*day), segOpts{state: catalog.StateRehydrated, localPath: "/tmp/r", sizeBytes: 60 * mb, hasArchive: true})
		m, _ := newManager(t, c, ConfigLayer{}, false)
		p, _ := m.Preview(ctx, Change{FieldMaxAge: sp("7d")})
		if p.Confirmation != ConfirmNone || p.Totals.Segments != 0 {
			t.Errorf("preview = %+v", p)
		}
	})
}

// Segments sealed in the last hour are skipped by a pass, whatever
// their window. The degree counts them, so a backfill doesn't preview
// as "nothing affected" and delete an hour later.
func TestPreview158_ProtectedLater(t *testing.T) {
	ctx := context.Background()
	day := 24 * time.Hour
	justNow := mgrNow.Add(-5 * time.Minute)

	t.Run("max_age", func(t *testing.T) {
		c := openCatalog(t)
		for i := 10; i >= 1; i-- {
			insertSegment(t, c, fmt.Sprintf("d%02d", i), mgrNow.Add(time.Duration(-i)*day), segOpts{localPath: "/tmp/x", sizeBytes: 60 * mb, sealedAt: justNow})
		}
		m, _ := newManager(t, c, ConfigLayer{}, false)
		p, _ := m.Preview(ctx, Change{FieldMaxAge: sp("7d")})
		if p.Totals.Segments != 0 || p.Added.Segments != 0 {
			t.Errorf("the next pass should take nothing: %+v", p.Totals)
		}
		if p.ProtectedLater.Segments != 3 || p.ProtectedLater.NoArchiveCopy.Segments != 3 || p.ProtectedLater.Bytes != 180*mb || p.Confirmation != ConfirmAcknowledge {
			t.Errorf("protected later = %+v, degree %s", p.ProtectedLater, p.Confirmation)
		}
		// What the current policy takes later anyway doesn't count.
		if _, _, err := apply158(m, ctx, Change{FieldMaxAge: sp("7d")}, true, Reviewed{}, "a"); err != nil {
			t.Fatal(err)
		}
		p, _ = m.Preview(ctx, Change{FieldMaxSize: sp("900MB")})
		if p.ProtectedLater.Segments != 0 || p.Confirmation != ConfirmNone {
			t.Errorf("unchanged later plan: %+v, degree %s", p.ProtectedLater, p.Confirmation)
		}
	})

	t.Run("max_size met by the next pass", func(t *testing.T) {
		c := openCatalog(t)
		// Oldest two are protected; the next four are not. 6 x 60MB =
		// 360MB against a 200MB cap: 160MB over, so the pass takes three
		// unprotected segments (180MB) and the cap is met.
		for i := 6; i >= 1; i-- {
			o := segOpts{localPath: "/tmp/x", sizeBytes: 60 * mb}
			if i >= 5 {
				o.sealedAt = justNow
			}
			insertSegment(t, c, fmt.Sprintf("d%02d", i), mgrNow.Add(time.Duration(-i)*day), o)
		}
		m, _ := newManager(t, c, ConfigLayer{}, false)
		p, _ := m.Preview(ctx, Change{FieldMaxSize: sp("200MB")})
		if p.Totals.Segments != 3 || p.Actions[0].SegmentID != "d04" {
			t.Errorf("next pass = %+v", p.Actions)
		}
		if p.ProtectedLater.Segments != 0 {
			t.Errorf("protected later = %+v, want none: the cap is met after the next pass", p.ProtectedLater)
		}
	})

	t.Run("max_size not met by the next pass", func(t *testing.T) {
		c := openCatalog(t)
		// Five protected, one not: the pass can free only 60MB of the
		// 160MB overage, so two protected segments follow.
		for i := 6; i >= 1; i-- {
			o := segOpts{localPath: "/tmp/x", sizeBytes: 60 * mb}
			if i >= 2 {
				o.sealedAt = justNow
			}
			insertSegment(t, c, fmt.Sprintf("d%02d", i), mgrNow.Add(time.Duration(-i)*day), o)
		}
		m, _ := newManager(t, c, ConfigLayer{}, false)
		p, _ := m.Preview(ctx, Change{FieldMaxSize: sp("200MB")})
		if p.Totals.Segments != 1 || p.Actions[0].SegmentID != "d01" {
			t.Errorf("next pass = %+v", p.Actions)
		}
		if p.ProtectedLater.Segments != 2 || p.ProtectedLater.Bytes != 120*mb {
			t.Errorf("protected later = %+v, want 2 segments", p.ProtectedLater)
		}
	})
}

func TestPlanSegments158_Exclude(t *testing.T) {
	c := openCatalog(t)
	seedOld(t, c, 6, 60*mb, false)
	_, e := newManager(t, c, ConfigLayer{}, false)
	segs, now, err := e.ListForPlan(context.Background())
	if err != nil || len(segs) != 6 || !now.Equal(mgrNow) {
		t.Fatalf("ListForPlan: %d segs at %v, err=%v", len(segs), now, err)
	}
	p := Policy{MaxSize: 200 * mb}
	full := e.PlanSegments(segs, now, p, PlanOptions{})
	if len(full.Actions) != 3 || full.Evaluated != 6 {
		t.Fatalf("plan = %+v", full)
	}
	// With the two oldest gone, 240MB is left: one more goes.
	rest := e.PlanSegments(segs, now, p, PlanOptions{Exclude: map[string]bool{"d06": true, "d05": true}})
	if len(rest.Actions) != 1 || rest.Actions[0].SegmentID != "d04" || rest.Evaluated != 4 {
		t.Errorf("plan with exclude = %+v", rest)
	}
	// A catalog change after the read is not seen: the plan is pure.
	insertSegment(t, c, "late", mgrNow.Add(-30*24*time.Hour), segOpts{localPath: "/tmp/x", sizeBytes: 60 * mb})
	if again := e.PlanSegments(segs, now, p, PlanOptions{}); len(again.Actions) != 3 {
		t.Errorf("plan after an insert = %+v", again)
	}
}

func TestApply158_ConfirmAndReviewed(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	seedOld(t, c, 10, 60*mb, false)
	m, e := newManager(t, c, ConfigLayer{}, true)

	// Without confirm nothing is written.
	p, _, err := apply158(m, ctx, Change{FieldMaxAge: sp("7d")}, false, Reviewed{}, "alice")
	var need *ConfirmationRequiredError
	if !errors.As(err, &need) || need.Stale || need.Preview.Confirmation != ConfirmConfirm || p.Totals.Segments != 3 {
		t.Fatalf("err = %v, preview = %+v", err, p)
	}
	if rows, _ := c.ListRetentionSettings(ctx); len(rows) != 0 {
		t.Fatalf("rows = %+v, want none", rows)
	}
	if e.Policy().MaxAge != 0 {
		t.Fatal("the policy changed without a confirm")
	}

	base := m.View().Base
	review := func(degree string) Reviewed { return Reviewed{Degree: degree, Base: base, At: mgrNow} }

	// A review at "confirm" can't pass a save that is "acknowledge".
	_, _, err = apply158(m, ctx, Change{FieldArchiveBeforeDelete: sp("false")}, true, review(ConfirmConfirm), "alice")
	if !errors.As(err, &need) || !need.Stale || need.Preview.Confirmation != ConfirmAcknowledge {
		t.Fatalf("escalation: err = %v", err)
	}
	// A review older than ten minutes is made again.
	old := review(ConfirmConfirm)
	old.At = mgrNow.Add(-11 * time.Minute)
	if _, _, err = apply158(m, ctx, Change{FieldMaxAge: sp("7d")}, true, old, "alice"); !errors.As(err, &need) || !need.Stale {
		t.Fatalf("old review: err = %v", err)
	}
	// A review of a higher degree than the save needs passes.
	if _, _, err = apply158(m, ctx, Change{FieldMaxAge: sp("7d")}, true, review(ConfirmAcknowledge), "alice"); err != nil {
		t.Fatalf("lower save-time degree: %v", err)
	}
	if e.Policy().MaxAge != 7*24*time.Hour {
		t.Errorf("policy = %+v", e.Policy())
	}
	// The base moved with that save, so the old review no longer holds,
	// even for a change that needs no confirm.
	if _, _, err = apply158(m, ctx, Change{FieldMaxSize: sp("900GB")}, false, review(ConfirmNone), "bob"); !errors.As(err, &need) || !need.Stale {
		t.Fatalf("stale base: err = %v", err)
	}
	// A reload changes the base too.
	base = m.View().Base
	m.SetConfig(ConfigLayer{MaxSize: "900GB", MaxSizeSource: SourceFile})
	if _, _, err = apply158(m, ctx, Change{FieldMaxAge: sp("8d")}, false, review(ConfirmNone), "bob"); !errors.As(err, &need) || !need.Stale {
		t.Fatalf("base after a reload: err = %v", err)
	}
	// Count drift alone doesn't: a segment appearing between review and
	// save leaves the degree and the base as they were.
	base = m.View().Base
	insertSegment(t, c, "d11", mgrNow.Add(-11*24*time.Hour), segOpts{localPath: "/tmp/x", sizeBytes: 60 * mb})
	if _, _, err = apply158(m, ctx, Change{FieldMaxAge: sp("6d")}, true, review(ConfirmConfirm), "bob"); err != nil {
		t.Fatalf("count drift: %v", err)
	}
}

// Reset to config can only loosen the policy, so it never needs a
// confirm; it still goes through the same code.
func TestApply158_ResetIsNone(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	seedOld(t, c, 10, 60*mb, false)
	m, e := newManager(t, c, ConfigLayer{}, true)
	if _, _, err := apply158(m, ctx, Change{FieldMaxAge: sp("7d"), FieldMaxSize: sp("300MB"), FieldArchiveBeforeDelete: sp("false")}, true, Reviewed{}, "alice"); err != nil {
		t.Fatal(err)
	}
	m.SetConfig(ConfigLayer{MaxSize: "500MB", MaxSizeSource: SourceFile})
	p, err := m.Preview(ctx, ResetChange())
	if err != nil || p.Confirmation != ConfirmNone || len(p.Changes) != 3 {
		t.Fatalf("preview = %+v err=%v", p, err)
	}
	if _, v, err := apply158(m, ctx, ResetChange(), false, Reviewed{}, "bob"); err != nil || v.Field(FieldMaxAge).Value != "" || !v.ArchiveBeforeDelete() || v.Field(FieldMaxSize).Ignored {
		t.Fatalf("reset: view = %+v err=%v", v, err)
	}
	if p := e.Policy(); p.MaxAge != 0 || p.MaxSize != 500*mb || !p.ArchiveBeforeDelete {
		t.Errorf("policy = %+v", p)
	}
}

// A save reschedules as a reload does (#207): a policy set where there
// was none wakes the loop, and clearing both limits does too.
func TestApply158_Reschedules(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	m, e := newManager(t, c, ConfigLayer{}, false)
	if _, _, err := apply158(m, ctx, Change{FieldMaxAge: sp("7d")}, false, Reviewed{}, "a"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-e.wake:
	default:
		t.Fatal("setting a policy did not wake the loop")
	}
	if _, _, err := apply158(m, ctx, Change{FieldMaxAge: sp("8d")}, false, Reviewed{}, "a"); err != nil {
		t.Fatal(err)
	}
	if len(e.wake) != 0 {
		t.Error("a changed limit should not reschedule")
	}
	if _, _, err := apply158(m, ctx, Change{FieldMaxAge: nil}, false, Reviewed{}, "a"); err != nil {
		t.Fatal(err)
	}
	if len(e.wake) != 1 {
		t.Error("clearing the policy did not wake the loop")
	}
}

// A pass that is running keeps the policy it started with; the save
// applies from the next one.
func TestApply158_RunningPassKeepsItsPolicy(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	seedSealed(t, c, 3)
	m, e, err := BuildManager(ctx, ManagerOptions{Catalog: c}, Options{Now: fixedNow(reloadNow), Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	// The pass takes its snapshot, then the save lands.
	snap := e.take()
	if _, _, err := apply158(m, ctx, Change{FieldMaxAge: sp("1d")}, true, Reviewed{}, "a"); err != nil {
		t.Fatal(err)
	}
	r, err := e.plan(ctx, snap)
	if err != nil || len(r.Actions) != 0 {
		t.Fatalf("the running pass planned %+v with the old policy, err=%v", r.Actions, err)
	}
	r, err = e.Plan(ctx)
	if err != nil || len(r.Actions) != 3 {
		t.Fatalf("the next pass planned %d actions, want 3 (err=%v)", len(r.Actions), err)
	}
}

func TestManager158_Concurrent(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	seedOld(t, c, 10, 60*mb, false)
	m, _ := newManager(t, c, ConfigLayer{}, false)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(3)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _, _ = apply158(m, ctx, Change{FieldMaxAge: sp(fmt.Sprintf("%dd", 20+i+j))}, true, Reviewed{}, "a")
			}
		}(i)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				cfg := ConfigLayer{}
				if j%2 == 0 {
					cfg = ConfigLayer{MaxSize: "900MB", MaxSizeSource: SourceFile}
				}
				_ = m.Describe(cfg)
				m.SetConfig(cfg)
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = m.Preview(ctx, Change{FieldMaxAge: sp("7d")})
				_ = m.View()
			}
		}()
	}
	wg.Wait()
	// Memory and the catalog agree at the end.
	rows, err := c.ListRetentionSettings(ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows = %+v err=%v", rows, err)
	}
	if got := m.View().Field(FieldMaxAge).UIValue; got == nil || *got != rows[0].Value.String {
		t.Errorf("memory has %v, the catalog %q", got, rows[0].Value.String)
	}
}

// apply158 saves ch and returns the preview and the view after it.
func apply158(m *Manager, ctx context.Context, ch Change, confirm bool, reviewed Reviewed, actor string) (Preview, View, error) {
	saved, err := m.Apply(ctx, ch, confirm, reviewed, actor)
	return saved.Preview, saved.After, err
}

// A whole-set write may send back a stored value config overrides: it
// changes nothing, so it is not a conflict, and the row stays.
func TestApply158_EchoedIgnoredValueIsNoConflict(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	m, _ := newManager(t, c, ConfigLayer{}, false)
	if _, err := m.Apply(ctx, Change{FieldMaxSize: sp("35GB")}, false, Reviewed{}, "alice"); err != nil {
		t.Fatal(err)
	}
	m.SetConfig(ConfigLayer{MaxSize: "20GB", MaxSizeSource: SourceFile})

	ch := ResetChange()
	ch[FieldMaxAge] = sp("30d")
	ch[FieldMaxSize] = sp("35GB")
	if _, err := m.Preview(ctx, ch); err != nil {
		t.Fatalf("preview: %v", err)
	}
	saved, err := m.Apply(ctx, ch, false, Reviewed{}, "bob")
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if len(saved.Written) != 1 || saved.Written[0] != FieldMaxAge {
		t.Errorf("written = %v, want max_age only", saved.Written)
	}
	if f := saved.After.Field(FieldMaxSize); f.Value != "20GB" || !f.Ignored || f.UIValue == nil || *f.UIValue != "35GB" {
		t.Errorf("max_size = %+v, want 20GB with 35GB still stored", f)
	}
	if f := saved.Before.Field(FieldMaxAge); f.Value != "" {
		t.Errorf("before max_age = %+v", f)
	}
	if f := saved.After.Field(FieldMaxAge); f.Value != "30d" || f.Source != SourceUI {
		t.Errorf("after max_age = %+v", f)
	}
	// A different value for the config-set field is still refused.
	ch[FieldMaxSize] = sp("36GB")
	var conflict *ConflictError
	if _, err := m.Apply(ctx, ch, false, Reviewed{}, "bob"); !errors.As(err, &conflict) || conflict.Field != FieldMaxSize || conflict.Source != SourceFile {
		t.Errorf("err = %v, want a file conflict on max_size", err)
	}
}

// A stored value dropped as invalid at startup reads as absent, so a
// save that clears it shows no change, yet it writes the row.
func TestApply158_ClearingAnInvalidRowIsWritten(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	if _, err := c.SetRetentionSettings(ctx, []catalog.RetentionSetting{
		{Field: FieldMaxSize, Value: sql.NullString{String: "99999999999GB", Valid: true}, UpdatedAt: mgrNow.Add(-time.Hour), UpdatedBy: "old"},
	}); err != nil {
		t.Fatal(err)
	}
	m, _ := newManager(t, c, ConfigLayer{}, false)
	saved, err := m.Apply(ctx, ResetChange(), false, Reviewed{}, "bob")
	if err != nil {
		t.Fatal(err)
	}
	if len(saved.Preview.Changes) != 0 {
		t.Errorf("changes = %+v, want none", saved.Preview.Changes)
	}
	if len(saved.Written) != 1 || saved.Written[0] != FieldMaxSize || saved.After.ChangedBy != "bob" {
		t.Errorf("written = %v, changed by %q", saved.Written, saved.After.ChangedBy)
	}
	rows, _ := c.ListRetentionSettings(ctx)
	if len(rows) != 1 || rows[0].Value.Valid {
		t.Errorf("rows = %+v", rows)
	}
	// A second reset finds nothing to write.
	if saved, err = m.Apply(ctx, ResetChange(), false, Reviewed{}, "carol"); err != nil || len(saved.Written) != 0 || saved.After.ChangedBy != "bob" {
		t.Errorf("second reset: written=%v by=%q err=%v", saved.Written, saved.After.ChangedBy, err)
	}
}

// The preview's four plans come from one catalog read: a segment that
// disappears right after it, when the clock is read, is still in every
// count.
func TestPreview158_OneCatalogRead(t *testing.T) {
	ctx := context.Background()
	c := openCatalog(t)
	seedOld(t, c, 10, 60*mb, false)
	// d00 was sealed just now, so only the later plans can take it.
	insertSegment(t, c, "d00", mgrNow.Add(-3*time.Hour), segOpts{localPath: "/tmp/x", sizeBytes: 60 * mb, sealedAt: mgrNow.Add(-5 * time.Minute)})
	drop := false
	clock := func() time.Time {
		if drop {
			if _, err := c.DB().ExecContext(ctx, `DELETE FROM segments`); err != nil {
				t.Errorf("delete: %v", err)
			}
		}
		return mgrNow
	}
	m, _, err := BuildManager(ctx, ManagerOptions{Catalog: c}, Options{Now: clock, Logger: silentLogger()})
	if err != nil {
		t.Fatal(err)
	}
	drop = true
	p, err := m.Preview(ctx, Change{FieldMaxAge: sp("1h")})
	if err != nil {
		t.Fatal(err)
	}
	if p.Evaluated != 11 || p.Totals.Segments != 10 || p.ProtectedLater.Segments != 1 {
		t.Errorf("evaluated=%d totals=%d later=%d, want 11, 10 and 1", p.Evaluated, p.Totals.Segments, p.ProtectedLater.Segments)
	}
	if p.OldestLocalBefore == nil || p.OldestLocalAfter == nil {
		t.Errorf("oldest = %v -> %v", p.OldestLocalBefore, p.OldestLocalAfter)
	}
}
