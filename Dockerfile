# backup-stack: one static binary (API, admin UI, scheduler), plus rsync and
# the OpenSSH client for directory syncs to and from lab hosts, and restic for
# the encrypted off-site copy (docs/offsite-backups.md).
#   docker build -t backup-stack:dev .
FROM golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/backup-stack ./cmd/backup-stack

# restic: a pinned release, verified against the sha256 from the release's
# official SHA256SUMS (bookworm's packaged restic is too old). To upgrade, change
# the version and both hashes together.
FROM debian:bookworm-slim AS restic
ARG TARGETARCH
ARG RESTIC_VERSION=0.18.1
ARG RESTIC_SHA256_AMD64=680838f19d67151adba227e1570cdd8af12c19cf1735783ed1ba928bc41f363d
ARG RESTIC_SHA256_ARM64=87f53fddde38764095e9c058a3b31834052c37e5826d2acf34e18923c006bd45
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl bzip2 ca-certificates \
 && case "${TARGETARCH:-amd64}" in \
      amd64) sum="$RESTIC_SHA256_AMD64" ;; \
      arm64) sum="$RESTIC_SHA256_ARM64" ;; \
      *) echo "unsupported arch ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
 && curl -fsSL -o /tmp/restic.bz2 "https://github.com/restic/restic/releases/download/v${RESTIC_VERSION}/restic_${RESTIC_VERSION}_linux_${TARGETARCH:-amd64}.bz2" \
 && echo "${sum}  /tmp/restic.bz2" | sha256sum -c - \
 && bunzip2 -c /tmp/restic.bz2 > /usr/local/bin/restic \
 && chmod 0755 /usr/local/bin/restic \
 && /usr/local/bin/restic version

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends rsync openssh-client ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --gid 65532 backupstack \
 && useradd --uid 65532 --gid 65532 --home-dir /data --no-create-home --shell /usr/sbin/nologin backupstack \
 && mkdir -p /data && chown 65532:65532 /data
COPY --from=build /out/backup-stack /usr/local/bin/backup-stack
COPY --from=restic /usr/local/bin/restic /usr/local/bin/restic
USER 65532:65532
# HOME is the data volume so ssh has somewhere to put its state; known_hosts
# itself comes from the mounted Secret (BACKUP_STACK_SSH_KNOWN_HOSTS).
ENV HOME=/data BACKUP_STACK_DB=/data/backup-stack.db BACKUP_STACK_ADDR=:8481 BACKUP_STACK_RESTIC=/usr/local/bin/restic
EXPOSE 8481
VOLUME /data
ENTRYPOINT ["/usr/local/bin/backup-stack"]
CMD ["serve"]
