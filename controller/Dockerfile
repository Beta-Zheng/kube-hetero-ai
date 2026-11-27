FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/controller ./cmd/controller

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/controller /usr/local/bin/controller
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/controller"]
