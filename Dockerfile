# Build stage
FROM golang:1.25-bookworm AS builder

WORKDIR /build

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build with CGO enabled for sqlite3
RUN CGO_ENABLED=1 GOOS=linux go build -a -installsuffix cgo -o poolbot ./cmd/poolbot

# Runtime stage
FROM debian:bookworm-slim

WORKDIR /app

# Install ca-certificates for HTTPS and SQLite runtime dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates sqlite3 && \
    rm -rf /var/lib/apt/lists/*

# Copy binary from builder
COPY --from=builder /build/poolbot .

# Create directories for data and logs
RUN mkdir -p /app/data /app/logs && \
    useradd -m -u 1000 appuser && \
    chown -R appuser:appuser /app

# Switch to non-root user
USER appuser

# Volumes for persistence
VOLUME ["/app/data", "/app/logs"]

# Run the application
CMD ["./poolbot"]
