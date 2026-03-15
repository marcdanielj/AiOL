# AiOL Anti-Monopoly Processor Dockerfile
FROM golang:1.23-bookworm AS builder

WORKDIR /app
COPY services/antimonopoly/go.mod ./
RUN go mod download 2>/dev/null || true

COPY services/antimonopoly/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /amp-server .

# ─── Runtime ─────────────────────────────────────────────────

FROM gcr.io/distroless/static-debian12

COPY --from=builder /amp-server /amp-server

EXPOSE 50053
ENTRYPOINT ["/amp-server"]
