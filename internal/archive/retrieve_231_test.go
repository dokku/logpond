package archive

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// #231: archives are placed by window, and rehydrate finds both the
// keys written before (by the earliest event's hour) and after.

// accessDenied is S3's 403 for a missing key to a caller without
// s3:ListBucket.
type accessDenied struct{}

func (accessDenied) Error() string     { return "api error AccessDenied: Access Denied" }
func (accessDenied) ErrorCode() string { return "AccessDenied" }

// recordingS3 records the keys GetObject asks for and can answer 403
// for a missing one.
type recordingS3 struct {
	*fakeS3
	mu     sync.Mutex
	gets   []string
	deny   bool
	failOn string // a key whose GET fails with another error
}

func (r *recordingS3) GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	r.mu.Lock()
	r.gets = append(r.gets, *in.Key)
	deny, failOn := r.deny, r.failOn
	r.mu.Unlock()
	if failOn != "" && *in.Key == failOn {
		return nil, errors.New("connection reset")
	}
	out, err := r.fakeS3.GetObject(ctx, in, opts...)
	if err != nil && deny && isNotFound(err) {
		return nil, accessDenied{}
	}
	return out, err
}

// moveTo moves every object under key folder from to folder to.
func (r *recordingS3) moveTo(t *testing.T, from, to string) {
	t.Helper()
	r.fakeS3.mu.Lock()
	defer r.fakeS3.mu.Unlock()
	moved := 0
	for k, v := range r.fakeS3.objects {
		if strings.HasPrefix(k, from) {
			r.fakeS3.objects[to+strings.TrimPrefix(k, from)] = v
			delete(r.fakeS3.objects, k)
			moved++
		}
	}
	if moved == 0 {
		t.Fatalf("nothing under %s", from)
	}
}

// lateRef is the ref of window 2026-05-12 14:00 holding a late event
// from 2026-05-09 03:17, as RefFromSegment builds it.
func lateRef(t *testing.T, parquet, sha string) SegmentRef {
	r := ref(t, parquet, sha)
	r.TimeStart = time.Date(2026, 5, 9, 3, 17, 0, 0, time.UTC)
	r.WindowStart = time.Date(2026, 5, 12, 14, 0, 0, 0, time.UTC)
	r.WindowEnd = r.WindowStart.Add(time.Hour)
	return r
}

func TestS3Backend_Retrieve_FindsLegacyAndWindowKeys(t *testing.T) {
	const (
		windowDir = "bkt/p/segments/2026/05/12/14/"
		legacyDir = "bkt/p/segments/2026/05/09/03/"
	)
	for _, tc := range []struct {
		name   string
		legacy bool   // the object sits at the event-hour key, as before #231
		s3URL  string // the catalog's s3_url
		deny   bool
	}{
		{name: "window key", s3URL: "s3://bkt/p/segments/2026/05/12/14/segment-202605121400.parquet"},
		{name: "legacy key from s3_url", legacy: true, s3URL: "s3://bkt/p/segments/2026/05/09/03/segment-202605121400.parquet"},
		{name: "legacy key without s3_url", legacy: true},
		{name: "s3_url from another bucket", legacy: true, s3URL: "s3://old-bucket/p/segments/2026/05/09/03/segment-202605121400.parquet"},
		{name: "403 for missing keys", legacy: true, deny: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			body := []byte("late-parquet")
			parquet := writeFile(t, dir, "segment-202605121400.parquet", body)
			fake := &recordingS3{fakeS3: newFakeS3()}
			b, err := NewS3Backend(S3Options{Client: fake, Bucket: "bkt", Prefix: "p"})
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			r := lateRef(t, parquet, sha256Hex(body))
			if _, err := b.Archive(ctx, r); err != nil {
				t.Fatal(err)
			}
			if tc.legacy {
				fake.moveTo(t, windowDir, legacyDir)
			}
			fake.deny = tc.deny
			r.S3URL = tc.s3URL
			res, err := b.Retrieve(ctx, r, filepath.Join(dir, "out"))
			if err != nil {
				t.Fatalf("retrieve: %v (gets %v)", err, fake.gets)
			}
			if res.Manifest.ParquetSHA256 != sha256Hex(body) {
				t.Fatalf("manifest %+v", res.Manifest)
			}
			seen := map[string]bool{}
			for _, k := range fake.gets {
				if seen[k] {
					t.Fatalf("key %s fetched twice: %v", k, fake.gets)
				}
				seen[k] = true
			}
		})
	}
}

func TestS3Backend_Retrieve_ReportsTheMeaningfulError(t *testing.T) {
	dir := t.TempDir()
	parquet := writeFile(t, dir, "segment-202605121400.parquet", []byte("x"))
	ctx := context.Background()

	// Nothing archived: every key is missing, the error says not found.
	fake := &recordingS3{fakeS3: newFakeS3()}
	b, _ := NewS3Backend(S3Options{Client: fake, Bucket: "bkt", Prefix: "p"})
	if _, err := b.Retrieve(ctx, lateRef(t, parquet, ""), filepath.Join(dir, "a")); err == nil || !isNotFound(err) {
		t.Fatalf("missing everywhere: %v", err)
	}
	if len(fake.gets) != 2 {
		t.Fatalf("gets %v, want the window and legacy manifests", fake.gets)
	}

	// A failure that is not a missing key wins over the not-found ones.
	fake = &recordingS3{fakeS3: newFakeS3(), deny: true, failOn: "p/segments/2026/05/09/03/segment-202605121400.manifest.json"}
	b, _ = NewS3Backend(S3Options{Client: fake, Bucket: "bkt", Prefix: "p"})
	if _, err := b.Retrieve(ctx, lateRef(t, parquet, ""), filepath.Join(dir, "b")); err == nil || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("want the connection error, got %v", err)
	}

	// With only 403s the first one is reported, so a real permission
	// problem shows.
	fake = &recordingS3{fakeS3: newFakeS3(), deny: true}
	b, _ = NewS3Backend(S3Options{Client: fake, Bucket: "bkt", Prefix: "p"})
	if _, err := b.Retrieve(ctx, lateRef(t, parquet, ""), filepath.Join(dir, "c")); err == nil || !isAccessDenied(err) {
		t.Fatalf("want access denied, got %v", err)
	}
}

// The script backend's LOGPOND_SEGMENT_TIME_START and _END are the
// window, as documented.
func TestSegmentEnv_Window(t *testing.T) {
	r := lateRef(t, writeFile(t, t.TempDir(), "p.parquet", []byte("x")), "")
	env := segmentEnv(r)
	if env["LOGPOND_SEGMENT_TIME_START"] != "2026-05-12T14:00:00Z" || env["LOGPOND_SEGMENT_TIME_END"] != "2026-05-12T15:00:00Z" {
		t.Fatalf("env %v", env)
	}
}

// The manifest keeps the events' bounds and adds the window.
func TestS3Backend_ManifestCarriesWindow(t *testing.T) {
	dir := t.TempDir()
	body := []byte("late-parquet")
	parquet := writeFile(t, dir, "segment-202605121400.parquet", body)
	b, _ := NewS3Backend(S3Options{Client: newFakeS3(), Bucket: "bkt"})
	r := lateRef(t, parquet, sha256Hex(body))
	res, err := b.Archive(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	m := res.Manifest
	if !m.TimeStart.Equal(r.TimeStart) || !m.WindowStart.Equal(r.WindowStart) || !m.WindowEnd.Equal(r.WindowEnd) {
		t.Fatalf("manifest %+v", m)
	}
}
