# 构建阶段：使用 Alpine 版 Go 1.23 镜像编译网关二进制。
FROM golang:1.23-alpine AS builder

WORKDIR /src
# 先单独复制模块描述文件下载依赖，使源码变动不会导致依赖层缓存失效。
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
# 关闭 CGO 生成纯静态二进制，便于在精简运行镜像中直接执行。
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/gateway ./cmd/gateway

# 运行阶段：仅保留 CA 证书与时区数据，缩小攻击面与镜像体积。
FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
# 只拷贝编译产物，不携带源码与 Go 工具链。
COPY --from=builder /out/gateway /usr/local/bin/gateway
# 默认监听端口，与配置中 LISTEN_ADDR 的默认值 :8080 一致。
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/gateway"]
