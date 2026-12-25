// Package config loads Logpond's configuration from YAML files and
// environment variables. The reference table for fields lives in PRD §7.11.1.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dokku/logpond/internal/fieldpath"
	"github.com/dokku/logpond/internal/promote"
	"gopkg.in/yaml.v3"
)

// EnvPrefix is prepended to every environment variable Logpond reads
// (except the Dokku-compatible bare PORT).
const EnvPrefix = "LOGPOND_"

// Config is the in-memory representation of a Logpond configuration.
//
// Each field's `reloadable` tag marks whether the field can change via
// SIGHUP / POST /api/admin/reload. Fields tagged `reloadable:"true"` may
// differ between an old and a new Config in (*Config).Reloadable; others
// require a process restart.
//
// Each field's `secret` tag marks what the startup log and
// GET /api/admin/config may show (secret.go). A string is hidden unless
// it or a field above it is tagged secret:"false", so a new field in an
// untagged section (archive, auth, sources) is hidden until marked.
type Config struct {
	ListenAddress   string `yaml:"listen_address" reloadable:"false" secret:"false"`
	Port            int    `yaml:"port" reloadable:"false" secret:"false"`
	DataDir         string `yaml:"data_dir" reloadable:"false" secret:"false"`
	SegmentWindow   string `yaml:"segment_window" reloadable:"false" secret:"false"`
	SealingInterval string `yaml:"sealing_interval" reloadable:"false" secret:"false"`
	LogLevel        string `yaml:"log_level" reloadable:"true" secret:"false"`

	// ExpectedLoad is the event size and rate the internal limits are
	// derived from (PRD §8.6.3, #192); see internal/limits.
	ExpectedLoad ExpectedLoad `yaml:"expected_load" secret:"false"`
	MemoryLimits MemoryLimits `yaml:"memory_limits" secret:"false"`
	Storage      Storage      `yaml:"storage" secret:"false"`
	Query        Query        `yaml:"query" secret:"false"`
	Facets       Facets       `yaml:"facets" secret:"false"`
	LiveTail     LiveTail     `yaml:"live_tail" secret:"false"`
	Retention    Retention    `yaml:"retention" secret:"false"`
	Rehydration  Rehydration  `yaml:"rehydration" secret:"false"`
	Archive      Archive      `yaml:"archive"`
	Alerts       Alerts       `yaml:"alerts" secret:"false"`
	Auth         Auth         `yaml:"auth"`
	Audit        Audit        `yaml:"audit" secret:"false"`

	// DuckDB holds DuckDB settings that are not memory limits (#141).
	// It is unrelated to memory_limits.duckdb, the open limit.
	DuckDB DuckDB `yaml:"duckdb" secret:"false"`

	// PromotedAttributes lists attribute fields sealing also stores as
	// typed top-level columns (PRD §7.2). A reload applies to segments
	// sealed afterwards; sealed segments keep the columns they have.
	PromotedAttributes []PromotedAttribute `yaml:"promoted_attributes" reloadable:"true" secret:"false"`

	Sources []Source `yaml:"sources" reloadable:"true"`

	// IngestTokenEnv records, per source, the tokens that came from
	// LOGPOND_INGEST_TOKEN__<source>, IngestTokenFile the source's own
	// tokens before that merge, and SourcesFromJSON whether
	// LOGPOND_SOURCES_JSON supplied the sources, so the Sources tab can
	// say where each config token comes from (#160). Set by Load only;
	// yaml:"-" keeps them out of the file, the env walk and the reload
	// diff, as TrustedProxiesExplicit is.
	IngestTokenEnv  map[string][]string `yaml:"-" json:"-" secret:"true"`
	IngestTokenFile map[string][]string `yaml:"-" json:"-" secret:"true"`
	SourcesFromJSON bool                `yaml:"-" json:"-" secret:"false"`
	// SourcesBuiltin is true when neither the file nor
	// LOGPOND_SOURCES_JSON has a sources key, so Sources is the built-in
	// `default` source. Its paths are then defaults the Sources tab may
	// override, not config (#159). Set by Load only.
	SourcesBuiltin bool  `yaml:"-" json:"-" secret:"false"`
	Theme          Theme `yaml:"theme" secret:"false"`
}

// PromotedAttribute names one attribute field to promote and its type
// (string, number or bool).
type PromotedAttribute struct {
	Field string `yaml:"field" json:"field"`
	Type  string `yaml:"type" json:"type"`
}

// ExpectedLoad is the expected event size and rate (#192). Every
// memory_limits and storage value left empty is derived from it.
type ExpectedLoad struct {
	// EventSize is the typical NDJSON line in bytes, without the
	// newline, read with ParseSize (1KB is 1,024 bytes).
	EventSize       string `yaml:"event_size" reloadable:"false"`
	EventsPerSecond int64  `yaml:"events_per_second" reloadable:"false"`
}

// MemoryLimits overrides the derived memory limits (#192). An empty
// value, or a size of 0, derives the limit from expected_load.
type MemoryLimits struct {
	// DuckDB and Seal are handed to DuckDB as written, so MB is 10^6
	// bytes there (ParseDuckDBSize).
	DuckDB     string `yaml:"duckdb" reloadable:"false"`
	Seal       string `yaml:"seal" reloadable:"false"`
	RingBuffer string `yaml:"ring_buffer" reloadable:"false"`
	// IngestRequests bounds the decoded body bytes held by in-flight
	// ingest requests; see docs/internals/notes/136-ingest-inflight.md.
	IngestRequests string `yaml:"ingest_requests" reloadable:"false"`
	// SealedReads is the memory every read of sealed Parquet segments
	// shares (#173): DuckDB's memory_limit, split into per-statement
	// grants. "" derives it from expected_load; an explicit value is
	// at least MinSealedReadBytes.
	SealedReads string `yaml:"sealed_reads" reloadable:"false"`
}

// Storage overrides the derived active-segment storage settings (#192).
// Empty or 0 derives the value from expected_load.
type Storage struct {
	CheckpointThreshold     string `yaml:"checkpoint_threshold" reloadable:"false"`
	SealCheckpointThreshold string `yaml:"seal_checkpoint_threshold" reloadable:"false"`
	ActiveRowGroupRows      int    `yaml:"active_row_group_rows" reloadable:"false"`
	// DiskReserve is the free space ingest stops at (#144); "" or 0 is
	// derived from the expected load and ingest's observed write rate.
	DiskReserve string `yaml:"disk_reserve" reloadable:"false"`
}

// DuckDB overrides the derived DuckDB settings that are not memory
// limits (#141). seal_threads is its only setting: duckdb.open_threads
// and duckdb.sealed_read_threads are reported by GET /api/admin/config
// but not set, and a key for them here is ignored.
type DuckDB struct {
	// SealThreads is the thread count a seal's final copy runs on; 0
	// derives it, which is 1 (PRD §8.6.3, #141). Values above 4 are
	// clamped to 4 and the host's CPUs.
	SealThreads int `yaml:"seal_threads" reloadable:"false"`
}

// MaxSealThreadsSetting is the largest duckdb.seal_threads accepted.
// The limits package clamps the value to what has been measured (4), so
// a config written for a host's CPUs stays valid when that cap is raised.
const MaxSealThreadsSetting = 64

// Limits on expected_load (#192). An event can't be larger than the
// 32MB decompressed body cap, and both bounds keep the derived limits'
// arithmetic inside int64.
const (
	MaxExpectedEventSize = 32 << 20
	MaxExpectedRate      = 1_000_000
	// MaxExplicitSize bounds an explicit limit (1PiB), so the sums the
	// derived limits take of them cannot overflow int64.
	MaxExplicitSize = int64(1) << 50
	// MinSealedReadBytes is the smallest memory_limits.sealed_reads, as
	// DuckDB reads "64MB" (#173): the most one aggregation statement on
	// one thread is given (internal/limits.SealedReadFloor).
	MinSealedReadBytes = int64(64_000_000)
)

// Active row group bounds DuckDB enforces on ROW_GROUP_SIZE at the
// default storage version: a multiple of its vector size, at most its
// default row group size.
const (
	RowGroupMultiple = 2048
	MaxRowGroupRows  = 122880
)

type Query struct {
	MaxTimeRange string `yaml:"max_time_range" reloadable:"true"`
	// MaxTermSortRange caps the range of a search with a word term whose
	// first sort key is not timestamp, which reads every body in the
	// range (#245). 0 removes the cap.
	MaxTermSortRange string `yaml:"max_term_sort_range" reloadable:"false"`
	// ResultBodyLimit is the bytes of message, raw and each attribute
	// string POST /api/query returns per event (#142); an empty value is
	// the default, 0 returns them whole.
	ResultBodyLimit string `yaml:"result_body_limit" reloadable:"true"`
}

// DefaultResultBodyLimit is query.result_body_limit's default.
const DefaultResultBodyLimit = "4KiB"

// MinResultBodyLimit is the smallest non-zero query.result_body_limit:
// a smaller one can cut a 4-byte character to nothing.
const MinResultBodyLimit = 256

// ResultBodyLimitBytes is query.result_body_limit in bytes: the default
// when it is empty, 0 to return bodies whole. A value Validate refuses
// reads as the default.
func (q Query) ResultBodyLimitBytes() int64 {
	s := strings.TrimSpace(q.ResultBodyLimit)
	if s == "" {
		s = DefaultResultBodyLimit
	}
	n, err := ParseSize(s)
	if err != nil || n < 0 || (n > 0 && n < MinResultBodyLimit) {
		n, _ = ParseSize(DefaultResultBodyLimit)
	}
	return n
}

type Facets struct {
	SegmentSampleSize     int           `yaml:"segment_sample_size" reloadable:"true"`
	DefaultCardinalityCap int           `yaml:"default_cardinality_cap" reloadable:"true"`
	Builtin               BuiltinFacets `yaml:"builtin"`
	Custom                []CustomFacet `yaml:"custom" reloadable:"true"`
}

type BuiltinFacets struct {
	Service BuiltinFacet `yaml:"service"`
	Level   BuiltinFacet `yaml:"level"`
	Host    BuiltinFacet `yaml:"host"`
	Source  BuiltinFacet `yaml:"source"`
}

// BuiltinFacet holds a built-in facet's config. Cap 0 (or below) means
// unset: the facet uses a cap set from the UI or API, else its default.
// A cap set here wins over one set from the UI (#155).
type BuiltinFacet struct {
	Cap int `yaml:"cap" reloadable:"true"`
}

type CustomFacet struct {
	Name           string `yaml:"name" json:"name"`
	Field          string `yaml:"field" json:"field"`
	DisplayLabel   string `yaml:"display_label" json:"display_label,omitempty"`
	CardinalityCap int    `yaml:"cardinality_cap" json:"cardinality_cap,omitempty"`
	ValueType      string `yaml:"value_type" json:"value_type,omitempty"`
}

type LiveTail struct {
	RateCap    int `yaml:"rate_cap" reloadable:"true"`
	MaxClients int `yaml:"max_clients" reloadable:"true"`
	// ByteCap is the most frame bytes a second one live tail client is
	// sent (#142); an empty value is the default.
	ByteCap string `yaml:"byte_cap" reloadable:"true"`
}

// DefaultLiveTailByteCap is live_tail.byte_cap's default.
const DefaultLiveTailByteCap = "1MiB"

// MinLiveTailByteCap is the smallest live_tail.byte_cap: a frame of
// an event cut at the default query.result_body_limit fits in it.
const MinLiveTailByteCap = 16 << 10

// ByteCapBytes is live_tail.byte_cap in bytes, the default when it is
// empty. A value Validate refuses reads as the default.
func (l LiveTail) ByteCapBytes() int64 {
	s := strings.TrimSpace(l.ByteCap)
	if s == "" {
		s = DefaultLiveTailByteCap
	}
	n, err := ParseSize(s)
	if err != nil || n < MinLiveTailByteCap {
		n, _ = ParseSize(DefaultLiveTailByteCap)
	}
	return n
}

type Retention struct {
	MaxAge              string `yaml:"max_age" reloadable:"true"`
	MaxSize             string `yaml:"max_size" reloadable:"true"`
	ArchiveBeforeDelete bool   `yaml:"archive_before_delete" reloadable:"true"`
	EvaluationInterval  string `yaml:"evaluation_interval" reloadable:"true"`

	// #158: where max_age, max_size and archive_before_delete were set,
	// RetentionFromFile, RetentionFromEnvVar or "" for not set in
	// config. Load fills them; a value set from the Admin page applies
	// only to a field config does not set. They have no YAML name, so
	// reload diffs and the env walk skip them.
	MaxAgeSource              string `yaml:"-"`
	MaxSizeSource             string `yaml:"-"`
	ArchiveBeforeDeleteSource string `yaml:"-"`
}

// Sources of a retention key set in config (#158).
const (
	RetentionFromFile   = "file"
	RetentionFromEnvVar = "env"
)

// Env vars of the three retention keys the Admin page can also set.
const (
	EnvRetentionMaxAge              = EnvPrefix + "RETENTION_MAX_AGE"
	EnvRetentionMaxSize             = EnvPrefix + "RETENTION_MAX_SIZE"
	EnvRetentionArchiveBeforeDelete = EnvPrefix + "RETENTION_ARCHIVE_BEFORE_DELETE"
)

// markRetentionFile records which retention keys the config file set.
// archive_before_delete defaults to true, so its presence is read from
// a second decode into a pointer: a key with no value or null sets
// nothing.
func (c *Config) markRetentionFile(data []byte) {
	if c.Retention.MaxAge != "" {
		c.Retention.MaxAgeSource = RetentionFromFile
	}
	if c.Retention.MaxSize != "" {
		c.Retention.MaxSizeSource = RetentionFromFile
	}
	var probe struct {
		Retention struct {
			ArchiveBeforeDelete *bool `yaml:"archive_before_delete"`
		} `yaml:"retention"`
	}
	// The file already parsed into Config, so an error here is not
	// expected; it leaves the key as not set.
	if err := yaml.Unmarshal(data, &probe); err == nil && probe.Retention.ArchiveBeforeDelete != nil {
		c.Retention.ArchiveBeforeDeleteSource = RetentionFromFile
	}
}

// markRetentionEnv records which retention keys an env var set, after
// applyEnv. An empty max_age or max_size is unset whatever set it.
func (c *Config) markRetentionEnv() {
	if _, ok := os.LookupEnv(EnvRetentionMaxAge); ok {
		c.Retention.MaxAgeSource = RetentionFromEnvVar
	}
	if _, ok := os.LookupEnv(EnvRetentionMaxSize); ok {
		c.Retention.MaxSizeSource = RetentionFromEnvVar
	}
	if _, ok := os.LookupEnv(EnvRetentionArchiveBeforeDelete); ok {
		c.Retention.ArchiveBeforeDeleteSource = RetentionFromEnvVar
	}
	if c.Retention.MaxAge == "" {
		c.Retention.MaxAgeSource = ""
	}
	if c.Retention.MaxSize == "" {
		c.Retention.MaxSizeSource = ""
	}
}

// Alerts configures the saved-query alert checks (PRD §7.13).
type Alerts struct {
	CheckInterval       string `yaml:"check_interval" reloadable:"false"`
	MaxConcurrentChecks int    `yaml:"max_concurrent_checks" reloadable:"false"`
	WebhookTimeout      string `yaml:"webhook_timeout" reloadable:"false"`
	ScriptTimeout       string `yaml:"script_timeout" reloadable:"false"`
	BaseURL             string `yaml:"base_url" reloadable:"false" secret:"url"`
}

type Rehydration struct {
	TTLDays int `yaml:"ttl_days" reloadable:"true"`
}

// MaxRehydrationTTLDays is the longest time limit, in days, a rehydrated
// segment can have (#156): the cap on rehydration.ttl_days, on ttl_days
// and extend_days in the API, and on how far away an extended limit can
// be. internal/rehydration defines its MaxTTLDays from this; it lives
// here because config must not import rehydration.
const MaxRehydrationTTLDays = 365

type Archive struct {
	Backend string `yaml:"backend" reloadable:"false" secret:"false"`
	S3      S3     `yaml:"s3"`
	Script  Script `yaml:"script"`
}

type S3 struct {
	Endpoint        string `yaml:"endpoint" reloadable:"true" secret:"url"`
	Bucket          string `yaml:"bucket" reloadable:"true" secret:"false"`
	Prefix          string `yaml:"prefix" reloadable:"true" secret:"false"`
	Region          string `yaml:"region" reloadable:"true" secret:"false"`
	AccessKeyID     string `yaml:"access_key_id" reloadable:"true" secret:"true"`
	SecretAccessKey string `yaml:"secret_access_key" reloadable:"true" secret:"true"`
}

type Script struct {
	Path    string            `yaml:"path" reloadable:"true" secret:"false"`
	Timeout string            `yaml:"timeout" reloadable:"true" secret:"false"`
	Env     map[string]string `yaml:"env" reloadable:"true" secret:"true"`
}

type Source struct {
	Name string `yaml:"name" json:"name" secret:"false"`
	// IngestTokens, if non-empty, requires every POST to /ingest/<name>
	// to present a matching `Authorization: Bearer <token>`. An empty
	// list preserves the local-Vector default (no auth). See PRD §7.1.5.
	IngestTokens []string            `yaml:"ingest_tokens" json:"ingest_tokens,omitempty" secret:"true"`
	Extract      map[string][]string `yaml:"extract" json:"extract" secret:"false"`
}

type Theme struct {
	Default string `yaml:"default" reloadable:"true"`
}

// Defaults returns the baseline configuration with every default value
// from PRD §7.11.1 applied.
func Defaults() *Config {
	return &Config{
		ListenAddress:   "0.0.0.0",
		Port:            8080,
		DataDir:         "/data",
		SegmentWindow:   "1h",
		SealingInterval: "60s",
		LogLevel:        "info",
		ExpectedLoad:    ExpectedLoad{EventSize: "1KB", EventsPerSecond: 1000},
		Query:           Query{MaxTimeRange: "7d", MaxTermSortRange: "24h", ResultBodyLimit: DefaultResultBodyLimit},
		Facets: Facets{
			SegmentSampleSize:     24,
			DefaultCardinalityCap: 50,
			// Built-in caps are unset (0) by default so a cap set in
			// config can be told apart from none (#155); the defaults
			// live in internal/facets.
		},
		LiveTail: LiveTail{RateCap: 100, MaxClients: 20, ByteCap: DefaultLiveTailByteCap},
		Retention: Retention{
			ArchiveBeforeDelete: true,
			EvaluationInterval:  "5m",
		},
		Rehydration: Rehydration{TTLDays: 7},
		Alerts: Alerts{
			CheckInterval:       "1m",
			MaxConcurrentChecks: 2,
			WebhookTimeout:      "10s",
			ScriptTimeout:       "30s",
		},
		Auth:  defaultAuth(),
		Audit: defaultAudit(),
		Archive: Archive{
			Backend: "none",
			S3:      S3{Prefix: "logpond/", Region: "auto"},
			Script:  Script{Timeout: "600s", Env: map[string]string{}},
		},
		Sources: []Source{{
			Name: "default",
			Extract: map[string][]string{
				"timestamp": {"timestamp", "ts", "time", "@timestamp"},
				"level":     {"level", "severity"},
				"message":   {"message", "msg"},
				"service":   {"service", "app"},
				"host":      {"host", "hostname"},
			},
		}},
		Theme: Theme{Default: "auto"},
	}
}

// Load reads the YAML file at path (if it exists), overlays environment
// overrides, and validates the result. An empty path skips file loading
// and uses defaults plus env overrides.
func Load(path string) (*Config, error) {
	c := Defaults()
	fileHasSources := false
	if path != "" {
		data, err := os.ReadFile(path)
		switch {
		case err == nil:
			if err := yaml.Unmarshal(data, c); err != nil {
				return nil, fmt.Errorf("parsing %s: %w", path, err)
			}
			c.markRetentionFile(data)
			fileHasSources = hasSourcesKey(data)
		case errors.Is(err, os.ErrNotExist):
			// Treat a missing file the same as no file: defaults + env.
		default:
			return nil, fmt.Errorf("reading %s: %w", path, err)
		}
	}
	if err := applyEnv(c); err != nil {
		return nil, err
	}
	c.markRetentionEnv()
	c.SourcesBuiltin = !fileHasSources && !c.SourcesFromJSON
	c.Auth.finishTrustedProxies()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// hasSourcesKey reports whether the file's top level has a `sources`
// key, whatever its value: an empty list and null both count. Load
// unmarshals onto Defaults(), which already holds the built-in source,
// so the value alone can't tell "no key" from a `default` source
// written out in the file (#159).
func hasSourcesKey(data []byte) bool {
	var probe struct {
		Sources yaml.Node `yaml:"sources"`
	}
	if err := yaml.Unmarshal(data, &probe); err != nil {
		return false
	}
	return probe.Sources.Kind != 0
}

func applyEnv(c *Config) error {
	// Dokku passes the bound port via plain PORT.
	if _, set := os.LookupEnv(EnvPrefix + "PORT"); !set {
		if v := os.Getenv("PORT"); v != "" {
			p, err := strconv.Atoi(v)
			if err != nil {
				return fmt.Errorf("PORT: %w", err)
			}
			c.Port = p
		}
	}

	if err := walkEnv(reflect.ValueOf(c).Elem(), ""); err != nil {
		return err
	}

	v, sourcesFromJSON := os.LookupEnv(EnvPrefix + "SOURCES_JSON")
	if sourcesFromJSON {
		var srcs []Source
		if err := json.Unmarshal([]byte(v), &srcs); err != nil {
			return fmt.Errorf("LOGPOND_SOURCES_JSON: %w", err)
		}
		c.Sources = srcs
	}
	if v, ok := os.LookupEnv(EnvPrefix + "FACETS_JSON"); ok {
		var fs []CustomFacet
		if err := json.Unmarshal([]byte(v), &fs); err != nil {
			return fmt.Errorf("LOGPOND_FACETS_JSON: %w", err)
		}
		c.Facets.Custom = fs
	}
	if v, ok := os.LookupEnv(EnvPrefix + "PROMOTED_ATTRIBUTES_JSON"); ok {
		var pa []PromotedAttribute
		if err := json.Unmarshal([]byte(v), &pa); err != nil {
			return fmt.Errorf("LOGPOND_PROMOTED_ATTRIBUTES_JSON: %w", err)
		}
		c.PromotedAttributes = pa
	}
	if v, ok := os.LookupEnv(EnvPrefix + "AUTH_PROXY_TRUSTED_PROXIES"); ok {
		c.Auth.Proxy.TrustedProxies = parseCommaList(v)
	}

	if v, ok := os.LookupEnv(EnvPrefix + "AUTH_ALLOWED_HOSTS"); ok {
		c.Auth.AllowedHosts = parseCommaList(v)
	}

	const scriptEnvPrefix = EnvPrefix + "ARCHIVE_SCRIPT_ENV__"
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, scriptEnvPrefix) {
			continue
		}
		rest := kv[len(scriptEnvPrefix):]
		eq := strings.IndexByte(rest, '=')
		if eq <= 0 {
			continue
		}
		key, val := rest[:eq], rest[eq+1:]
		if c.Archive.Script.Env == nil {
			c.Archive.Script.Env = map[string]string{}
		}
		c.Archive.Script.Env[key] = val
	}

	return applyIngestTokenEnv(c, sourcesFromJSON)
}

// applyIngestTokenEnv merges LOGPOND_INGEST_TOKEN__<source> into the
// sources. PRD §7.1.5: env-supplied tokens are a comma-separated list
// that appends to the YAML list (deduped). The suffix must be the exact
// name of a configured source (#237); any other suffix is an error,
// which never includes the variable's value.
func applyIngestTokenEnv(c *Config, sourcesFromJSON bool) error {
	const ingestTokenPrefix = EnvPrefix + "INGEST_TOKEN__"
	var unknown []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, ingestTokenPrefix) {
			continue
		}
		rest := kv[len(ingestTokenPrefix):]
		eq := strings.IndexByte(rest, '=')
		if eq < 0 {
			continue
		}
		sourceName, val := rest[:eq], rest[eq+1:]
		var tokens []string
		for _, t := range strings.Split(val, ",") {
			t = strings.TrimSpace(t)
			if t != "" {
				tokens = append(tokens, t)
			}
		}
		idx := -1
		for i := range c.Sources {
			if c.Sources[i].Name == sourceName {
				idx = i
				break
			}
		}
		if idx < 0 {
			unknown = append(unknown, sourceName)
			continue
		}
		if c.IngestTokenEnv == nil {
			c.IngestTokenEnv = map[string][]string{}
			c.IngestTokenFile = map[string][]string{}
		}
		if _, seen := c.IngestTokenFile[sourceName]; !seen {
			c.IngestTokenFile[sourceName] = append([]string{}, c.Sources[idx].IngestTokens...)
		}
		c.Sources[idx].IngestTokens = mergeTokens(c.Sources[idx].IngestTokens, tokens)
		c.IngestTokenEnv[sourceName] = mergeTokens(c.IngestTokenEnv[sourceName], tokens)
	}
	c.SourcesFromJSON = sourcesFromJSON
	if len(unknown) == 0 {
		return nil
	}
	// os.Environ's order is not fixed; sort so the error is stable.
	slices.Sort(unknown)
	names := make([]string, len(c.Sources))
	for i := range c.Sources {
		names[i] = c.Sources[i].Name
	}
	from := "configured"
	if sourcesFromJSON {
		from = "in LOGPOND_SOURCES_JSON"
	}
	msgs := make([]string, 0, len(unknown))
	for _, name := range unknown {
		var msg string
		if name == "" {
			msg = fmt.Sprintf("%s: the variable names no source", ingestTokenPrefix)
		} else {
			msg = fmt.Sprintf("%s%s: no source named %q is %s", ingestTokenPrefix, name, name, from)
			if lower := strings.ToLower(name); lower != name && slices.Contains(names, lower) {
				msg += fmt.Sprintf(" (did you mean %s%s? the suffix is the source name, which is lowercase)", ingestTokenPrefix, lower)
			}
		}
		msgs = append(msgs, msg)
	}
	return fmt.Errorf("%s (sources: %s); add the source to the config or unset the variable",
		strings.Join(msgs, "; "), strings.Join(names, ", "))
}

// Where a config token comes from (#160).
const (
	TokenOriginFile        = "file"
	TokenOriginEnv         = "env"
	TokenOriginSourcesJSON = "sources_json"
)

// TokenOrigin is one of a source's config tokens and where it came from:
// the config file, LOGPOND_INGEST_TOKEN__<source>, LOGPOND_SOURCES_JSON,
// or the file and the env var both.
type TokenOrigin struct {
	Token   string
	Origins []string
}

// IngestTokenOrigins returns the source's merged ingest tokens with
// their origins, in the merged order. It is empty for an unknown source.
func (c *Config) IngestTokenOrigins(source string) []TokenOrigin {
	var src *Source
	for i := range c.Sources {
		if c.Sources[i].Name == source {
			src = &c.Sources[i]
			break
		}
	}
	if src == nil {
		return nil
	}
	fromEnv := map[string]bool{}
	for _, t := range c.IngestTokenEnv[source] {
		fromEnv[t] = true
	}
	file, merged := c.IngestTokenFile[source]
	inFile := map[string]bool{}
	for _, t := range file {
		inFile[t] = true
	}
	out := make([]TokenOrigin, 0, len(src.IngestTokens))
	for _, t := range src.IngestTokens {
		var origins []string
		if !merged || inFile[t] {
			if c.SourcesFromJSON {
				origins = append(origins, TokenOriginSourcesJSON)
			} else {
				origins = append(origins, TokenOriginFile)
			}
		}
		if fromEnv[t] {
			origins = append(origins, TokenOriginEnv)
		}
		out = append(out, TokenOrigin{Token: t, Origins: origins})
	}
	return out
}

// mergeTokens appends b to a while dropping any token already present
// in a (preserving order). Used to combine YAML-supplied tokens with
// env-var-supplied tokens.
func mergeTokens(a, b []string) []string {
	seen := make(map[string]struct{}, len(a))
	for _, t := range a {
		seen[t] = struct{}{}
	}
	out := append([]string(nil), a...)
	for _, t := range b {
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

func walkEnv(v reflect.Value, prefix string) error {
	t := v.Type()
	for i := 0; i < v.NumField(); i++ {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		name := strings.Split(field.Tag.Get("yaml"), ",")[0]
		if name == "" || name == "-" {
			continue
		}
		path := name
		if prefix != "" {
			path = prefix + "_" + name
		}
		fv := v.Field(i)
		switch fv.Kind() {
		case reflect.Struct:
			if err := walkEnv(fv, path); err != nil {
				return err
			}
		case reflect.Slice, reflect.Map:
			// Slices and maps come from JSON-encoded specials.
			continue
		default:
			envName := EnvPrefix + strings.ToUpper(path)
			s, ok := os.LookupEnv(envName)
			if !ok {
				continue
			}
			if err := setScalar(fv, s); err != nil {
				return fmt.Errorf("%s: %w", envName, err)
			}
		}
	}
	return nil
}

func setScalar(fv reflect.Value, s string) error {
	switch fv.Kind() {
	case reflect.String:
		fv.SetString(s)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return err
		}
		fv.SetInt(n)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return err
		}
		fv.SetUint(n)
	case reflect.Bool:
		b, err := strconv.ParseBool(s)
		if err != nil {
			return err
		}
		fv.SetBool(b)
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return err
		}
		fv.SetFloat(f)
	default:
		return fmt.Errorf("unsupported field kind %s", fv.Kind())
	}
	return nil
}

var sourceNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

var validSegmentWindows = []time.Duration{
	5 * time.Minute, 10 * time.Minute, 15 * time.Minute, 30 * time.Minute,
	1 * time.Hour, 2 * time.Hour, 3 * time.Hour, 4 * time.Hour,
	6 * time.Hour, 8 * time.Hour, 12 * time.Hour, 24 * time.Hour,
}

// ParseDuration extends time.ParseDuration with a `d` (24h) suffix so
// configuration values like "7d" parse without needing a third-party
// helper.
func ParseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	if strings.HasSuffix(s, "d") {
		n, err := strconv.ParseFloat(strings.TrimSuffix(s, "d"), 64)
		if err != nil {
			return 0, err
		}
		return time.Duration(n * float64(24*time.Hour)), nil
	}
	return time.ParseDuration(s)
}

// ParseSize parses byte-size values with optional KB/MB/GB/TB or
// KiB/MiB/GiB/TiB suffixes (case-insensitive, decimal multipliers).
func ParseSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	upper := strings.ToUpper(s)
	multipliers := []struct {
		suffix string
		factor int64
	}{
		{"TIB", 1 << 40}, {"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10},
		{"TB", 1 << 40}, {"GB", 1 << 30}, {"MB", 1 << 20}, {"KB", 1 << 10},
		{"T", 1 << 40}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10},
		{"B", 1},
	}
	mult := int64(1)
	for _, m := range multipliers {
		if strings.HasSuffix(upper, m.suffix) {
			mult = m.factor
			s = s[:len(s)-len(m.suffix)]
			break
		}
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, err
	}
	return int64(n * float64(mult)), nil
}

// ParseLogLevel parses log_level (#257): "" means info, and anything
// else is slog's level syntax (debug, info, warn or error in any case,
// with an optional integer offset such as debug+2). Validate reports
// the user-facing error.
func ParseLogLevel(s string) (slog.Level, error) {
	if s == "" {
		return slog.LevelInfo, nil
	}
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(s)); err != nil {
		return slog.LevelInfo, err
	}
	return lvl, nil
}

// Validate ensures all fields are within accepted ranges. Errors from
// validation are concatenated so the operator sees every problem at once.
func (c *Config) Validate() error {
	var errs []string

	if w, err := ParseDuration(c.SegmentWindow); err != nil {
		errs = append(errs, fmt.Sprintf("segment_window: invalid duration %q", c.SegmentWindow))
	} else {
		match := false
		for _, v := range validSegmentWindows {
			if w == v {
				match = true
				break
			}
		}
		if !match {
			errs = append(errs, fmt.Sprintf("segment_window: must be one of %v; got %s", validSegmentWindows, w))
		}
	}

	if _, err := ParseLogLevel(c.LogLevel); err != nil {
		errs = append(errs, fmt.Sprintf("log_level: unknown level %q (use debug, info, warn or error)", c.LogLevel))
	}

	if _, err := ParseDuration(c.SealingInterval); err != nil {
		errs = append(errs, fmt.Sprintf("sealing_interval: invalid duration %q", c.SealingInterval))
	}
	if d, err := ParseDuration(c.Query.MaxTermSortRange); err != nil || d < 0 || strings.TrimSpace(c.Query.MaxTermSortRange) == "" {
		errs = append(errs, fmt.Sprintf("query.max_term_sort_range: invalid duration %q", c.Query.MaxTermSortRange))
	}
	if _, err := ParseDuration(c.Query.MaxTimeRange); err != nil {
		errs = append(errs, fmt.Sprintf("query.max_time_range: invalid duration %q", c.Query.MaxTimeRange))
	}
	if s := strings.TrimSpace(c.Query.ResultBodyLimit); s != "" {
		if n, err := ParseSize(s); err != nil || n < 0 || (n > 0 && n < MinResultBodyLimit) {
			errs = append(errs, fmt.Sprintf("query.result_body_limit: %q must be 0 or a size of at least %d bytes", c.Query.ResultBodyLimit, MinResultBodyLimit))
		}
	}
	if s := strings.TrimSpace(c.LiveTail.ByteCap); s != "" {
		if n, err := ParseSize(s); err != nil || n < MinLiveTailByteCap {
			errs = append(errs, fmt.Sprintf("live_tail.byte_cap: %q must be a size of at least 16KiB", c.LiveTail.ByteCap))
		}
	}
	if _, err := ParseDuration(c.Retention.EvaluationInterval); err != nil {
		errs = append(errs, fmt.Sprintf("retention.evaluation_interval: invalid duration %q", c.Retention.EvaluationInterval))
	}
	if c.Retention.MaxAge != "" {
		if _, err := ParseDuration(c.Retention.MaxAge); err != nil {
			errs = append(errs, fmt.Sprintf("retention.max_age: invalid duration %q", c.Retention.MaxAge))
		}
	}
	if c.Retention.MaxSize != "" {
		if _, err := ParseSize(c.Retention.MaxSize); err != nil {
			errs = append(errs, fmt.Sprintf("retention.max_size: invalid size %q", c.Retention.MaxSize))
		}
	}
	if c.Rehydration.TTLDays > MaxRehydrationTTLDays {
		errs = append(errs, fmt.Sprintf("rehydration.ttl_days: must be at most %d; got %d", MaxRehydrationTTLDays, c.Rehydration.TTLDays))
	}
	errs = append(errs, c.validateLimits()...)

	if c.Port <= 0 || c.Port > 65535 {
		errs = append(errs, fmt.Sprintf("port: %d outside 1-65535", c.Port))
	}

	seen := map[string]int{}
	for i, s := range c.Sources {
		if !sourceNameRE.MatchString(s.Name) {
			errs = append(errs, fmt.Sprintf("sources[%d].name: %q does not match %s", i, s.Name, sourceNameRE.String()))
		}
		if prev, ok := seen[s.Name]; ok {
			errs = append(errs, fmt.Sprintf("sources[%d].name: duplicate of sources[%d]", i, prev))
		}
		seen[s.Name] = i
		for j, tok := range s.IngestTokens {
			if tok == "" {
				errs = append(errs, fmt.Sprintf("sources[%d].ingest_tokens[%d]: empty token", i, j))
				continue
			}
			if strings.ContainsAny(tok, " \t\r\n") {
				errs = append(errs, fmt.Sprintf("sources[%d].ingest_tokens[%d]: contains whitespace", i, j))
			}
		}
		// Sorted so the errors come out in the same order every time.
		for _, field := range slices.Sorted(maps.Keys(s.Extract)) {
			for j, path := range s.Extract[field] {
				if _, err := fieldpath.Parse(path); err != nil {
					errs = append(errs, fmt.Sprintf("sources[%d].extract.%s[%d]: %v", i, field, j, err))
				}
			}
		}
	}

	switch c.Archive.Backend {
	case "none", "s3", "script":
	default:
		errs = append(errs, fmt.Sprintf("archive.backend: must be one of none|s3|script; got %q", c.Archive.Backend))
	}
	if c.Archive.Backend == "s3" && c.Archive.S3.Endpoint != "" && !validS3Endpoint(c.Archive.S3.Endpoint) {
		// Only the redacted value: url.Parse's error quotes the raw one.
		errs = append(errs, fmt.Sprintf(`archive.s3.endpoint: must be an http or https URL with a host, and no query string, fragment or "@" in its path; got %q`, RedactURL(c.Archive.S3.Endpoint)))
	}

	// #158: an archive backend with archive_before_delete on and no
	// limit in config is no longer refused, since a limit can come from
	// the Admin page. Startup and reloads warn instead (cmd/logpond).

	errs = append(errs, c.Alerts.validate()...)
	errs = append(errs, validatePromoted(c.PromotedAttributes)...)
	errs = append(errs, c.Facets.validateCaps()...)
	errs = append(errs, c.Auth.validate()...)
	errs = append(errs, c.Audit.validate()...)

	switch c.Theme.Default {
	case "", "auto", "light", "dark":
	default:
		errs = append(errs, fmt.Sprintf("theme.default: must be auto|light|dark; got %q", c.Theme.Default))
	}

	if len(errs) > 0 {
		return fmt.Errorf("config invalid: %s", strings.Join(errs, "; "))
	}
	return nil
}

// MaxFacetCap is the largest facet cap config takes (#185). It matches
// facets.MaxBuiltinCap; config can't import that package.
const MaxFacetCap = 1000

// validateCaps checks the custom facets' caps and the default cap: 0
// means the default (50 for the default cap itself), and anything below
// 0 or above MaxFacetCap is refused (#185). Built-in caps keep #155's
// rule: a value above MaxFacetCap is used as MaxFacetCap with a warning.
func (f Facets) validateCaps() []string {
	var errs []string
	if v := f.DefaultCardinalityCap; v < 0 || v > MaxFacetCap {
		errs = append(errs, fmt.Sprintf("facets.default_cardinality_cap: must be from 1 to %d, or 0 for 50; got %d", MaxFacetCap, v))
	}
	for i, cf := range f.Custom {
		if v := cf.CardinalityCap; v < 0 || v > MaxFacetCap {
			errs = append(errs, fmt.Sprintf("facets.custom[%d].cardinality_cap: must be from 1 to %d, or 0 for the default; got %d", i, MaxFacetCap, v))
		}
	}
	return errs
}

func validatePromoted(list []PromotedAttribute) []string {
	var errs []string
	if len(list) > promote.MaxFields {
		errs = append(errs, fmt.Sprintf("promoted_attributes: at most %d fields; got %d", promote.MaxFields, len(list)))
	}
	seen := map[string]int{}
	for i, p := range list {
		if err := promote.ValidateName(p.Field); err != nil {
			errs = append(errs, fmt.Sprintf("promoted_attributes[%d].field: %q %v", i, p.Field, err))
		}
		if !promote.Type(p.Type).Valid() {
			errs = append(errs, fmt.Sprintf("promoted_attributes[%d].type: must be string|number|bool; got %q", i, p.Type))
		}
		// #154: field identity ignores case, so attributes.Region next
		// to attributes.region is a duplicate too.
		// #224: attributes."a".b and attributes.a.b are one field too.
		key := p.Field
		if c, err := promote.CanonicalName(p.Field); err == nil {
			key = c
		}
		key = strings.ToLower(key)
		if prev, ok := seen[key]; ok {
			errs = append(errs, fmt.Sprintf("promoted_attributes[%d].field: duplicate of promoted_attributes[%d]", i, prev))
		}
		seen[key] = i
	}
	return errs
}

// Promoted returns the promoted attribute fields in the form the
// sealing and query code consume. Call it on a validated Config.
func (c *Config) Promoted() []promote.Field {
	if len(c.PromotedAttributes) == 0 {
		return nil
	}
	out := make([]promote.Field, 0, len(c.PromotedAttributes))
	for _, p := range c.PromotedAttributes {
		name := p.Field
		if canon, err := promote.CanonicalName(name); err == nil {
			name = canon
		}
		out = append(out, promote.Field{Name: name, Type: promote.Type(p.Type)})
	}
	return out
}

// Reloadable compares c to nextC and returns the dotted-path names of
// fields that differ but are not flagged reloadable in the struct tags.
// An empty slice means a SIGHUP-style reload is safe.
func (c *Config) Reloadable(nextC *Config) []string {
	var viol []string
	diffStruct(reflect.ValueOf(c).Elem(), reflect.ValueOf(nextC).Elem(), "", &viol)
	return viol
}

func diffStruct(a, b reflect.Value, path string, viol *[]string) {
	t := a.Type()
	for i := 0; i < a.NumField(); i++ {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		name := strings.Split(field.Tag.Get("yaml"), ",")[0]
		if name == "" || name == "-" {
			continue
		}
		p := name
		if path != "" {
			p = path + "." + name
		}
		av := a.Field(i)
		bv := b.Field(i)
		if av.Kind() == reflect.Struct && field.Tag.Get("reloadable") == "" {
			diffStruct(av, bv, p, viol)
			continue
		}
		if !reflect.DeepEqual(av.Interface(), bv.Interface()) {
			if !strings.EqualFold(field.Tag.Get("reloadable"), "true") {
				*viol = append(*viol, p)
			}
		}
	}
}

// validS3Endpoint reports whether s is an endpoint the S3 client can use
// without repeating its credentials in an error (#258). The SDK refuses
// an endpoint that doesn't parse, has a query or isn't http(s), with an
// error that quotes it whole, and when part of a password is read as
// the host, the rest lands in the query, fragment or path, which
// net/http's errors repeat.
func validS3Endpoint(s string) bool {
	_, ok := plainURL(s)
	return ok
}

// validBaseURL reports whether s can be alerts.base_url (#262). It is
// copied into every notification's link, so on top of the endpoint's
// rule a user name or password is refused. The endpoint's rule already
// refuses the shapes a password with a raw "/", "?" or "#" takes when
// url.Parse reads part of it as the host.
func validBaseURL(s string) bool {
	u, ok := plainURL(s)
	return ok && u.User == nil
}

// plainURL parses s and reports whether it is an http or https URL with a
// host, and no query string, fragment or "@" in its path, the rule
// archive.s3.endpoint (#258) and alerts.base_url (#262) share. An empty
// query ("https://host?") is refused too; an encoded "%40" in the path is
// not an "@" and passes.
func plainURL(s string) (*url.URL, bool) {
	u, err := url.Parse(s)
	if err != nil {
		return nil, false
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, false
	}
	if u.Hostname() == "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, false
	}
	if strings.Contains(u.EscapedPath(), "@") {
		return nil, false
	}
	return u, true
}

// validate checks the alerts block (PRD §7.13).
func (a Alerts) validate() []string {
	var errs []string
	for _, f := range []struct{ name, value string }{
		{"alerts.check_interval", a.CheckInterval},
		{"alerts.webhook_timeout", a.WebhookTimeout},
		{"alerts.script_timeout", a.ScriptTimeout},
	} {
		if d, err := ParseDuration(f.value); err != nil || d <= 0 {
			errs = append(errs, fmt.Sprintf("%s: invalid duration %q", f.name, f.value))
		}
	}
	if d, err := ParseDuration(a.CheckInterval); err == nil && d > 0 && d < 10*time.Second {
		errs = append(errs, fmt.Sprintf("alerts.check_interval: must be at least 10s; got %s", a.CheckInterval))
	}
	if a.MaxConcurrentChecks < 1 || a.MaxConcurrentChecks > 16 {
		errs = append(errs, fmt.Sprintf("alerts.max_concurrent_checks: must be 1-16; got %d", a.MaxConcurrentChecks))
	}
	if a.BaseURL != "" && !validBaseURL(a.BaseURL) {
		// Only the redacted value, as in GET /api/admin/config: url.Parse's
		// error quotes the raw one (#262).
		errs = append(errs, fmt.Sprintf(`alerts.base_url: must be an http or https URL with a host, and no user name or password, query string, fragment or "@" in its path; got %q`, RedactURL(a.BaseURL)))
	}
	return errs
}

// validateLimits checks expected_load and the limit overrides (#192).
func (c *Config) validateLimits() []string {
	var errs []string
	if n, err := ParseSize(c.ExpectedLoad.EventSize); err != nil || n < 1 || n > MaxExpectedEventSize {
		errs = append(errs, fmt.Sprintf("expected_load.event_size: must be a size from 1B to 32MB; got %q", c.ExpectedLoad.EventSize))
	}
	if r := c.ExpectedLoad.EventsPerSecond; r < 1 || r > MaxExpectedRate {
		errs = append(errs, fmt.Sprintf("expected_load.events_per_second: must be 1-%d; got %d", MaxExpectedRate, r))
	}
	for _, f := range []struct {
		name, value string
		parse       func(string) (int64, error)
	}{
		{"memory_limits.duckdb", c.MemoryLimits.DuckDB, ParseDuckDBSize},
		{"memory_limits.seal", c.MemoryLimits.Seal, ParseDuckDBSize},
		{"memory_limits.sealed_reads", c.MemoryLimits.SealedReads, ParseDuckDBSize},
		{"memory_limits.ring_buffer", c.MemoryLimits.RingBuffer, ParseSize},
		{"memory_limits.ingest_requests", c.MemoryLimits.IngestRequests, ParseSize},
		{"storage.checkpoint_threshold", c.Storage.CheckpointThreshold, ParseSize},
		{"storage.seal_checkpoint_threshold", c.Storage.SealCheckpointThreshold, ParseSize},
		{"storage.disk_reserve", c.Storage.DiskReserve, ParseSize},
	} {
		n, err := f.parse(f.value)
		switch {
		case err != nil || n < 0:
			errs = append(errs, fmt.Sprintf("%s: invalid size %q", f.name, f.value))
		case n > MaxExplicitSize:
			errs = append(errs, fmt.Sprintf("%s: must be at most 1PiB (1024TiB); got %q", f.name, f.value))
		}
	}
	if n, err := ParseDuckDBSize(c.MemoryLimits.SealedReads); err == nil && n > 0 && n < MinSealedReadBytes {
		errs = append(errs, fmt.Sprintf("memory_limits.sealed_reads: must be at least 64MB; got %q", c.MemoryLimits.SealedReads))
	}
	if n := c.Storage.ActiveRowGroupRows; n != 0 && (n < RowGroupMultiple || n > MaxRowGroupRows || n%RowGroupMultiple != 0) {
		errs = append(errs, fmt.Sprintf("storage.active_row_group_rows: must be a multiple of %d from %d to %d; got %d", RowGroupMultiple, RowGroupMultiple, MaxRowGroupRows, n))
	}
	if n := c.DuckDB.SealThreads; n < 0 || n > MaxSealThreadsSetting {
		errs = append(errs, fmt.Sprintf("duckdb.seal_threads: must be from 0 (derived) to %d; got %d", MaxSealThreadsSetting, n))
	}
	return errs
}

// ParseDuckDBSize parses a size the way DuckDB reads its memory_limit:
// KB, MB, GB and TB (and bare K, M, G, T) are powers of ten, KiB, MiB,
// GiB and TiB powers of two, and a bare number is bytes. Case is
// ignored and decimals are allowed. It accepts every form ParseSize
// does, so a config valid before #192 still parses; only the meaning
// of the decimal suffixes differs.
func ParseDuckDBSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	upper := strings.ToUpper(s)
	multipliers := []struct {
		suffix string
		factor float64
	}{
		{"TIB", 1 << 40}, {"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10},
		{"TB", 1e12}, {"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3},
		{"T", 1e12}, {"G", 1e9}, {"M", 1e6}, {"K", 1e3},
		{"B", 1},
	}
	mult := 1.0
	for _, m := range multipliers {
		if strings.HasSuffix(upper, m.suffix) {
			mult = m.factor
			s = s[:len(s)-len(m.suffix)]
			break
		}
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, err
	}
	return int64(n * mult), nil
}
