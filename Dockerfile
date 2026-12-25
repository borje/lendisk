# The lendisk container image (D2, COMPAT-2, OPS-7): the static binary on
# distroless static, which adds CA certificates (overflow targets, relay
# maps, webhooks) and time zones (replication.schedule is local time),
# and nothing that runs: no shell, no package manager.
#
# It runs as the unprivileged user nonroot (65532) and needs no
# capability, so run it with every capability dropped and a read-only
# root, as examples/default-nas/compose.yaml does:
#
#   docker run --read-only --tmpfs /tmp --cap-drop ALL \
#     --security-opt no-new-privileges --network host \
#     -v ./config:/etc/lendisk -v ./data:/var/lib/lendisk lendisk serve
#
# `docker build -t lendisk .` compiles lendisk from the source in the
# context, with nothing but Docker (BuildKit) on the host. The compiler
# runs on the building machine's own architecture and cross-compiles, so
# --platform linux/arm64 or linux/arm/v7 needs no emulation. It compiles
# one package at a time, to fit in a small machine's memory; on a larger
# one, --build-arg JOBS=4 is faster. --build-arg VERSION=... is what
# `lendisk` reports as its version.
#
# CI passes --build-arg BINARY=prebuilt instead: the image then holds the
# build job's own binaries, dist/linux-<arch>/lendisk (amd64, arm64,
# armv7), and the source stage is not run.
ARG BINARY=source

# The toolchain must be go.mod's version or later: this image never
# downloads another, so raise the two together.
FROM --platform=$BUILDPLATFORM golang:1.27.2-alpine@sha256:f92b6ef800e499660581efdabdf25d9d817a9d124eaf900924f0504e7e27e12d AS source
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd cmd
COPY internal internal
ARG TARGETOS
ARG TARGETARCH
ARG TARGETVARIANT
ARG VERSION=dev
ARG JOBS=1
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH GOARM=${TARGETVARIANT#v} \
    go build -p "$JOBS" -trimpath \
      -ldflags "-s -w -X github.com/borje/lendisk/internal/version.Version=$VERSION" \
      -o /lendisk ./cmd/lendisk

FROM scratch AS prebuilt
ARG TARGETARCH
ARG TARGETVARIANT
COPY dist/linux-${TARGETARCH}${TARGETVARIANT}/lendisk /lendisk

FROM ${BINARY} AS binary

FROM gcr.io/distroless/static-debian13:nonroot@sha256:25ac8f0c3b2334a9eb05452266bd4697864a8c8ef0ef71e5e6480d7f92868329

COPY --from=binary --chmod=0755 /lendisk /usr/local/bin/lendisk

USER 65532:65532
# The config and data directories, the only volumes (D2), created owned
# by nonroot so a named volume starts writable; lendisk makes them 0700.
WORKDIR /var/lib/lendisk
WORKDIR /etc/lendisk
ENV LENDISK_CONFIG=/etc/lendisk/lendisk.toml \
    LENDISK_DATA_DIR=/var/lib/lendisk
VOLUME ["/etc/lendisk", "/var/lib/lendisk"]

ENTRYPOINT ["/usr/local/bin/lendisk"]
CMD ["serve"]
