# ── Build stage ───────────────────────────────────────────────────────────────
FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o mqtt-bench .

# ── Runtime stage ─────────────────────────────────────────────────────────────
FROM alpine:3.19

RUN apk add --no-cache ca-certificates

WORKDIR /app
COPY --from=builder /src/mqtt-bench ./mqtt-bench
COPY entrypoint.sh ./entrypoint.sh
RUN chmod +x /app/entrypoint.sh /app/mqtt-bench

ENTRYPOINT ["/app/entrypoint.sh"]