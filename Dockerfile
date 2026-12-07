# syntax=docker/dockerfile:1

# VerdorDaemon 纯 Go 零 CGO 多架构生产镜像（含 git 与 procps，支持容器内工作区与 Hub Relay 远控）
#
# 本地快速构建：
#   docker build --build-arg VERSION=0.3.0-dev -t verdor-daemon:local .

FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=0.1.0-dev
ARG PUBKEY=

WORKDIR /workspace/VerdorAI/VerdorDaemon

# 先挂载依赖描述，最大化 Docker 层缓存命中。
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    CGO_ENABLED=0 go mod download

COPY . .

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    LDFLAGS="-s -w -X main.daemonVersion=${VERSION}"; \
    if [ -n "${PUBKEY}" ]; then \
      LDFLAGS="${LDFLAGS} -X github.com/VerdorAI/VerdorDaemon/internal/updater.DefaultEd25519PublicKeyBase64=${PUBKEY}"; \
    fi; \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-amd64} \
      go build -trimpath -ldflags "${LDFLAGS}" -o /out/verdor ./cmd/verdor

FROM alpine:3.21 AS runtime

LABEL org.opencontainers.image.title="VerdorDaemon" \
      org.opencontainers.image.description="Autonomous multi-harness agent daemon for Verdor (幽篁)" \
      org.opencontainers.image.url="https://verdor.dev" \
      org.opencontainers.image.source="https://github.com/VerdorAI/VerdorDaemon" \
      org.opencontainers.image.documentation="https://github.com/VerdorAI/VerdorDaemon#readme" \
      org.opencontainers.image.vendor="VerdorAI" \
      org.opencontainers.image.licenses="MIT"

RUN apk add --no-cache ca-certificates tzdata git procps \
    && addgroup -g 10001 -S verdor \
    && adduser -u 10001 -S -G verdor -h /home/verdor -s /bin/sh verdor \
    && mkdir -p /home/verdor/.verdor /workspace \
    && chown -R 10001:10001 /home/verdor /workspace \
    && chmod 0700 /home/verdor/.verdor

COPY --from=builder /out/verdor /usr/local/bin/verdor

ENV HOME=/home/verdor \
    SHELL=/bin/sh

VOLUME ["/home/verdor/.verdor"]

USER 10001:10001
WORKDIR /workspace

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD verdor ctl status --json | grep -q '"running":[[:space:]]*true' || exit 1

ENTRYPOINT ["/usr/local/bin/verdor"]
CMD ["daemon", "--foreground"]
