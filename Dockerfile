FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /music-server ./cmd/music-server

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /music-server /app/music-server
COPY schema.sql /app/schema.sql
VOLUME ["/app/data"]
EXPOSE 8090
ENV LISTEN_ADDR=":8090" \
    DATA_DIR="/app/data" \
    MAX_DISK_GB="50" \
    DOWNLOAD_WORKERS="10"
ENTRYPOINT ["/app/music-server"]
