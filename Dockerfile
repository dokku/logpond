# The optional `gomodcache` build context (.go-mod-cache/, filled by
# `make go-mod-cache`) holds Go module downloads; without it this empty
# stage stands in and `go mod download` fetches as before. Building this
# file needs BuildKit (`RUN --mount`).
FROM scratch AS gomodcache

FROM golang:1.27-bookworm AS builder

RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential bash curl ca-certificates jq openssl \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY go.mod go.sum ./
# Seed Go's download cache with the zips, .mod and .info files from
# `gomodcache`, never .ziphash files, so Go hashes every zip and checks it
# against go.sum. With every module seeded, nothing is fetched.
RUN --mount=type=bind,from=gomodcache,target=/gomodcache \
    dl="$(go env GOMODCACHE)/cache/download" \
 && mkdir -p "$dl" \
 && cd /gomodcache \
 && find . -type f \( -name '*.zip' -o -name '*.mod' -o -name '*.info' \) -not -path './sumdb/*' \
      -exec cp --parents -t "$dl" {} + \
 && cd /src \
 && go mod download
COPY . .

# Offline when the context holds a warm .vendor-cache/ (CI runs
# scripts/vendor.sh on the runner first); otherwise it downloads the npm
# tarballs, with retries.
RUN bash scripts/vendor.sh

ARG VERSION=0.0.0-dev
# Extra Go build tags, for example soaksample for soak-test builds.
ARG GO_TAGS=""
ENV CGO_ENABLED=1
RUN go build -trimpath -tags "${GO_TAGS}" -ldflags="-s -w -X main.version=${VERSION}" -o /out/logpond ./cmd/logpond

FROM debian:bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY --from=builder /out/logpond /usr/local/bin/logpond

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/logpond"]
