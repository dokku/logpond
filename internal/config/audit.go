package config

import (
	"fmt"
	"time"
)

// Audit configures the audit log (issue #157). It is recorded whether or
// not auth is on.
type Audit struct {
	Retention string `yaml:"retention" reloadable:"true"`
}

func defaultAudit() Audit { return Audit{Retention: "90d"} }

// RetentionDuration returns the parsed retention, defaulting to 90 days.
func (a Audit) RetentionDuration() time.Duration {
	d, err := ParseDuration(a.Retention)
	if err != nil || d <= 0 {
		return 90 * 24 * time.Hour
	}
	return d
}

func (a Audit) validate() []string {
	d, err := ParseDuration(a.Retention)
	if err != nil || a.Retention == "" {
		return []string{fmt.Sprintf("audit.retention: invalid duration %q", a.Retention)}
	}
	if d < 24*time.Hour {
		return []string{fmt.Sprintf("audit.retention: must be at least 1d; got %s", a.Retention)}
	}
	return nil
}
