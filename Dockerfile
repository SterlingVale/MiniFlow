# syntax=docker/dockerfile:1
# ─────────────────────────────────────────────────────────────────────────────
# MiniFlow 多阶段构建：一个镜像包含 master / worker / console / bench 四个可执行文件，
# docker-compose 中通过 command 选择要运行的角色。最终镜像基于 alpine，非 root 运行。
# ─────────────────────────────────────────────────────────────────────────────
FROM golang:1.23-alpine AS builder

WORKDIR /src
ENV CGO_ENABLED=0 GOOS=linux GOPROXY=https://goproxy.cn,direct

# 先拷贝依赖清单以利用 Docker 层缓存
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN go build -trimpath -ldflags="-s -w" -o /out/master  ./cmd/master  \
 && go build -trimpath -ldflags="-s -w" -o /out/worker  ./cmd/worker  \
 && go build -trimpath -ldflags="-s -w" -o /out/console ./cmd/console \
 && go build -trimpath -ldflags="-s -w" -o /out/bench   ./cmd/bench

# ─────────────────────────────────────────────────────────────────────────────
FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata \
 && addgroup -S miniflow -g 10001 \
 && adduser  -S miniflow -G miniflow -u 10001 -h /app \
 && mkdir -p /app /tmp/miniflow-worker \
 && chown -R miniflow:miniflow /app /tmp/miniflow-worker

WORKDIR /app
COPY --from=builder /out/ /app/

USER 10001:10001

# 默认角色是 master，compose/K8s 里通过 command 覆盖为 /app/worker 或 /app/console
CMD ["/app/master"]