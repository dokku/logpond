package limits

import "testing"

// #381: the flusher's batch cap.
func TestFlushBatchFor(t *testing.T) {
	for _, tc := range []struct {
		size   int64
		events int
		bytes  int64
	}{
		// 2 × rows events and OpenRowsBytes, max(128MB, 4 × rows × S):
		// the floor binds up to 8KB.
		{500, 32768, 128 * mb},
		{1 * kb, 32768, 128 * mb},
		{2 * kb, 16384, 128 * mb},
		{4 * kb, 8192, 128 * mb},
		{8 * kb, 4096, 128 * mb},
		{32 * kb, 4096, 4 * 2048 * 32 * kb},
	} {
		r := derive(tc.size, 1000)
		got := FlushBatchFor(r)
		if got.Events != tc.events || got.Bytes != tc.bytes {
			t.Errorf("%dB: got %+v, want %d events, %d bytes", tc.size, got, tc.events, tc.bytes)
		}
		// Over a row group, so a backlog's writes skip the WAL.
		if got.Events <= r.RowGroupRows {
			t.Errorf("%dB: %d events are not over the %d-row row group", tc.size, got.Events, r.RowGroupRows)
		}
	}
	// An explicit row group raises the count; the bytes bind before the
	// count, though at about 2GB neither caps a real ring buffer.
	r := Derive(Load{4 * kb, 1000}, Overrides{RowGroupRows: 122880}, GoMem{}, noHost, PRD86)
	if got := FlushBatchFor(r); got.Events != 245760 || got.Bytes != max(r.OpenRowsBytes, 122881*(2*4*kb+256)) {
		t.Errorf("explicit row group: got %+v", got)
	}
	// A small explicit open limit would put a 32KB drain under a row
	// group (128MB / about 65.8KB is about 1,945 events): the bytes are
	// raised to just over a row group of expected events.
	r = Derive(Load{32 * kb, 1000}, Overrides{OpenLimit: "128MB"}, GoMem{}, noHost, PRD86)
	got := FlushBatchFor(r)
	want := int64(2049) * (2*32*kb + 256)
	if got.Bytes != want {
		t.Errorf("explicit 128MB at 32KB: got %d bytes, want %d", got.Bytes, want)
	}
	if got.Bytes/(2*32*kb+256) <= int64(r.RowGroupRows) {
		t.Errorf("explicit 128MB at 32KB: a drain of %d bytes is not over a row group", got.Bytes)
	}
}
