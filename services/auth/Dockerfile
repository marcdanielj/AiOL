# AiOL Auth Service Dockerfile — Multi-stage Go build
FROM golang:1.23-bookworm AS builder

WORKDIR /app
COPY services/auth/go.mod ./
RUN go mod download 2>/dev/null || true

COPY services/auth/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /auth-server .

# ─── Runtime ─────────────────────────────────────────────────

FROM gcr.io/distroless/static-debian12

COPY --from=builder /auth-server /auth-server

EXPOSE 50051
ENTRYPOINT ["/auth-server"]
