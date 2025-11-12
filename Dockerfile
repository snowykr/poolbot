# Build stage
FROM golang:1.25-bookworm AS builder

WORKDIR /build

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build with CGO disabled (using pure Go PostgreSQL driver)
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o poolbot ./cmd/poolbot

# Runtime stage
FROM debian:bookworm-slim

WORKDIR /app

# Install ca-certificates for HTTPS
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Copy binary from builder
COPY --from=builder /build/poolbot .

# Create directory for logs and setup user
RUN mkdir -p /app/logs && \
    useradd -m -u 1000 appuser && \
    chown -R appuser:appuser /app

# Switch to non-root user
USER appuser

# Volume for logs
VOLUME ["/app/logs"]

# Run the application
CMD ["./poolbot"]
