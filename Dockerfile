# 一体化镜像：前端 build → 嵌入 Go 二进制 → alpine 运行时
#
# 三阶段构建：
#   1) frontend-builder — node + pnpm 跑 `vite build`，产物在 /web/dist
#   2) go-builder       — 把 dist 拷到 web/dist，go build 通过 //go:embed 嵌入二进制
#   3) runtime          — 极小 alpine 镜像只放一个静态二进制
#
# 由于第二阶段需要 frontend 产物，构建 context 必须是 repo 根目录：
#   docker build -t upstream-ops:dev .
#   或在 docker-compose 里写 context: .

# ---------- Stage 1: 前端 ----------
FROM mirror.gcr.io/library/node:20-alpine AS frontend-builder
WORKDIR /web

# pnpm-workspace.yaml 用了 allowBuilds: 这种 pnpm 10.4+ 才支持的字段，
# corepack 默认的 pnpm shim 版本可能太旧，显式 pin 一个已知兼容版本。
RUN corepack enable && corepack prepare pnpm@10.4.0 --activate

# 先拷依赖清单走缓存层
COPY frontend/package.json frontend/pnpm-lock.yaml frontend/pnpm-workspace.yaml ./
# 不用 --frozen-lockfile：lockfile 不严格匹配时只警告不报错；
# 在 CI 里如果发现 lockfile 已经稳定可信，可以改回 --frozen-lockfile 锁定可复现性。
RUN --mount=type=cache,id=upstream-ops-pnpm-store,target=/pnpm/store \
    pnpm config set store-dir /pnpm/store && \
    pnpm install --no-frozen-lockfile

# 再拷源码，build 产物在 /web/dist
COPY frontend/ ./
RUN pnpm build

# ---------- Stage 2: 后端 ----------
# 与 go.mod 的 go 1.25.0 保持一致（x/text v0.39.0 等安全升级要求 go >= 1.25）
FROM docker.m.daocloud.io/library/golang:1.25-alpine AS go-builder
WORKDIR /src

# 先 go.mod / go.sum 走缓存
COPY go.mod go.sum ./
RUN --mount=type=cache,id=upstream-ops-go-mod,target=/go/pkg/mod \
    go mod download

# 然后整份源码
COPY . ./

# 关键：把前端 dist 替换掉占位的 web/dist，让 //go:embed 抓到真东西
RUN rm -rf ./web/dist
COPY --from=frontend-builder /web/dist ./web/dist

RUN --mount=type=cache,id=upstream-ops-go-build,target=/root/.cache/go-build \
    --mount=type=cache,id=upstream-ops-go-mod,target=/go/pkg/mod \
    CGO_ENABLED=0 GOOS=linux go build \
        -trimpath \
        -ldflags="-s -w" \
        -o /out/upstream-ops \
        ./cmd/server

# ---------- Stage 3: 运行时 ----------
# 加固：非 root 运行（审计 MEDIUM）——容器内 RCE 不再直接获得 root，
# 且写入 ./data 挂载卷的文件不再以 root 属主落到宿主机。
FROM mirror.gcr.io/library/alpine:3.20
RUN apk add --no-cache ca-certificates tzdata wget && \
    addgroup -g 10001 -S app && \
    adduser -u 10001 -S -G app app && \
    mkdir -p /app/data && \
    chown -R app:app /app
WORKDIR /app
COPY --from=go-builder /out/upstream-ops /usr/local/bin/upstream-ops
USER app
EXPOSE 8418 8420
ENTRYPOINT ["upstream-ops"]
