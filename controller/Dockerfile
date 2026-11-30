# 多阶段构建：先用 golang 镜像编译，再把产物复制到精简的运行镜像，减小最终体积。
FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY . .
# CGO_ENABLED=0 生成静态二进制，便于在无 libc 的 alpine 运行镜像中直接执行；
# 产物对应 cmd/controller 入口包。
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/controller ./cmd/controller

# 运行阶段只需 CA 证书：控制器通过 HTTPS 访问 Kubernetes API 与下游 Agent/Gateway。
FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/controller /usr/local/bin/controller
# 8090 为 /healthz 与 /metrics 服务端口，与 Config.ListenAddr 默认值一致。
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/controller"]
