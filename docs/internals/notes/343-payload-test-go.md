# #343 Keep the UI payload test stable across Go

**The payload test gzips with klauspost/compress, not compress/gzip.** Go 1.27 replaced `compress/flate`'s encoder with klauspost/compress's, so `TestStaticPayload_UnderBudget` measured the same assets at 74,367 bytes on Go 1.26.3 and 76,888 on Go 1.27.4, and a UI change could pass CI and fail locally. `gzippedSize` now uses `github.com/klauspost/compress/gzip` v1.20.1 (already in `go.mod` as an indirect dependency, now direct) at level 6, the standard library's default level. At every level from 1 to 9 it gives the same sizes as Go 1.27.4's standard library, and it gives the same sizes on every toolchain: the deflate output matched on Go 1.26.3 and 1.27.4, on darwin/arm64, linux/amd64, linux/386, linux/arm64 and with `-tags purego`. Its `flate` and `gzip` packages have no assembly, and its GOARCH-dependent `internal/le` and `internal/regmask` paths change how bytes are loaded, not the output. The gzip header's MTIME differs from the standard library's, so the files are not byte-identical, but their sizes are. Level 6 is written out because the package's `NewWriter` and `DefaultCompression` mean level 5, which gives 77,841 bytes.

| Compressor, level | go1.26.3 | go1.27.4 |
| --- | ---: | ---: |
| compress/gzip, 6 (before) | 74,367 | 76,888 |
| klauspost/compress/gzip, 6 (now) | 76,888 | 76,888 |

**The budget is 100 KiB, by the user's choice.** The switch raised the measured total on CI's toolchain from 74,367 to 76,888 bytes, which left 936 bytes under the 76 KiB budget. The user raised `payloadBudget` to 100 KiB (102,400 bytes). The figures recorded before #343 (57,862 to 74,367 bytes) were measured with Go 1.26's encoder and are not comparable with the new ones.

**A klauspost/compress bump can move the number.** Dependabot groups Go minor and patch bumps into one "go" pull request. If that pull request fails this test, the compressor changed, not the UI.

The other option, measuring only on `go.mod`'s toolchain and skipping elsewhere, was not taken: a developer on a newer Go would never get the check locally.
