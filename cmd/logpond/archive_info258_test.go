package main

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/dokku/logpond/internal/config"
)

// #258: the Admin view's archive info shows archive.s3.endpoint with its
// credentials hidden, by the rule GET /api/admin/config uses, and a
// reload to an endpoint the S3 client can't use is refused without
// showing them.

func TestDescribeArchive_RedactsEndpoint(t *testing.T) {
	for in, want := range map[string]string{
		"https://user:pass@minio:9000": "https://***@minio:9000",
		"user:pass@minio:9000":         "***@minio:9000",
		"https://minio:9000":           "https://minio:9000",
		"":                             "",
	} {
		cfg := config.Defaults()
		cfg.Archive.Backend = "s3"
		cfg.Archive.S3.Endpoint = in
		cfg.Archive.S3.Bucket = "logs"
		cfg.Archive.S3.Prefix = "rotated/"
		info := describeArchive(cfg, nil)
		if info.Endpoint != want {
			t.Errorf("%q: Endpoint = %q, want %q", in, info.Endpoint, want)
		}
		if strings.Contains(info.Endpoint, "pass") {
			t.Errorf("%q: Endpoint shows the password: %q", in, info.Endpoint)
		}
		if info.Kind != "s3" || info.Bucket != "logs" || info.Prefix != "rotated/" || info.Detail != "s3://logs/rotated/" {
			t.Errorf("%q: info = %+v", in, info)
		}
	}
}

func s3EndpointYaml(endpoint string) string {
	return "retention:\n  max_age: 30d\narchive:\n  backend: s3\n  s3:\n    bucket: logs\n    region: us-east-1\n" +
		"    access_key_id: AKIAEXAMPLE\n    secret_access_key: secret\n    prefix: logs/\n    endpoint: \"" + endpoint + "\"\n"
}

func TestReload_SchemelessEndpointRefused(t *testing.T) {
	h := setup207(t, s3EndpointYaml("https://user:pass1@minio:9000"))
	if got := h.uiSrv.ArchiveInfo().Endpoint; got != "https://***@minio:9000" {
		t.Fatalf("startup Endpoint = %q", got)
	}

	h.write(t, s3EndpointYaml("https://user:pass2@other:9000"))
	h.reload(t)
	if got := h.uiSrv.ArchiveInfo().Endpoint; got != "https://***@other:9000" {
		t.Fatalf("reloaded Endpoint = %q", got)
	}

	live, cur, info := h.live.Current(), h.r.current, h.uiSrv.ArchiveInfo()
	unchanged := func(what string) {
		t.Helper()
		if h.live.Current() != live || h.r.current != cur || h.uiSrv.ArchiveInfo() != info {
			t.Fatalf("%s applied part of the reload", what)
		}
	}
	h.write(t, s3EndpointYaml("user:pass3@minio:9000"))
	for _, dryRun := range []bool{false, true} {
		_, _, err := h.r.Reload(context.Background(), dryRun)
		if err == nil {
			t.Fatalf("dry run %v: scheme-less endpoint reloaded", dryRun)
		}
		if msg := err.Error(); !strings.Contains(msg, "archive.s3.endpoint") || !strings.Contains(msg, "***@minio:9000") || strings.Contains(msg, "pass3") {
			t.Fatalf("dry run %v: err = %q", dryRun, msg)
		}
		unchanged("a refused reload")
	}

	rr := serveReload(h, context.Background(), `{}`)
	if rr.Code == http.StatusOK {
		t.Fatalf("POST /api/admin/reload = 200: %s", rr.Body.String())
	}
	if body := rr.Body.String(); !strings.Contains(body, "***@minio:9000") || strings.Contains(body, "pass3") {
		t.Fatalf("POST /api/admin/reload body: %s", body)
	}
	unchanged("a refused POST /api/admin/reload")
}
