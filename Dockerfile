# Build stage
FROM golang:1.21-alpine AS builder

WORKDIR /build

# Install build dependencies
RUN apk add --no-cache gcc musl-dev sqlite-dev

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build the application
RUN CGO_ENABLED=1 GOOS=linux go build -a -installsuffix cgo -o poolbot ./cmd/poolbot

# Runtime stage
FROM alpine:latest

WORKDIR /app

# Install runtime dependencies
RUN apk add --no-cache ca-certificates sqlite-libs tzdata && \
    adduser -D -u 1000 appuser && \
    mkdir -p /app/logs /app/data /app/migrations && \
    chown -R appuser:appuser /app

# Copy binary and migrations from builder
COPY --from=builder /build/poolbot /app/
COPY --from=builder /build/migrations /app/migrations/

# Switch to non-root user
USER appuser

# Set timezone
ENV TZ=Asia/Seoul

# Run the application
CMD ["/app/poolbot"]
