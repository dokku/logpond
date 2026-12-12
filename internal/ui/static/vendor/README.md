Run `scripts/vendor.sh` from the repo root to populate this directory with
the pinned versions of htmx, htmx-ext-ws, Alpine.js and the IBM Plex Mono
web fonts (Latin subset, Regular, Medium and SemiBold, with their SIL Open
Font License). The Dockerfile runs the same script during image build;
locally you only need to run it once per dependency-version bump.

The script downloads each package's npm tarball from the URL in
`internal/ui/package-lock.json`, checks it against the lockfile's
`integrity` hash and extracts the files from it. Verified tarballs are
kept in `.vendor-cache/` at the repo root, so later runs and image builds
need no network. `make vendor-test` checks that.

Versions are tracked in `VERSIONS` after a successful fetch.
