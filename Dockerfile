# Build stage
FROM golang:1.25.9-bookworm AS builder

WORKDIR /build

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        cmake \
        curl \
        git \
        make \
        nasm \
        ninja-build \
        pkg-config \
        zip \
        unzip && \
    rm -rf /var/lib/apt/lists/*

ENV PKG_CONFIG_PATH=/root/.local/lib/pkgconfig
ENV LD_LIBRARY_PATH=/root/.local/lib

ARG GODAVE_INSTALLER_COMMIT=977ec02b706f6f09156138a3aa2c273f5daff565
ARG GODAVE_INSTALLER_SHA256=5f6e3021612a3e769d5118875e5d4b5bf6d5e26e10e5e69dfe53ccbb87e987bb
ARG LIBDAVE_COMMIT=d6874165b9a7c8d2cc59712c7aceaa8dffb189b4

COPY scripts/install_libdave.sh scripts/install_libdave.sh
RUN GODAVE_INSTALLER_COMMIT="${GODAVE_INSTALLER_COMMIT}" \
    GODAVE_INSTALLER_SHA256="${GODAVE_INSTALLER_SHA256}" \
    LIBDAVE_COMMIT="${LIBDAVE_COMMIT}" \
    FORCE_BUILD=1 \
    SHELL=/bin/bash \
    scripts/install_libdave.sh

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build with CGO enabled for libdave-backed DAVE voice support
RUN CGO_ENABLED=1 GOOS=linux go build -o poolbot ./cmd/poolbot

# Runtime stage
FROM debian:bookworm-slim

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates ffmpeg libstdc++6 && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /root/.local/lib /usr/local/lib

ENV LD_LIBRARY_PATH=/usr/local/lib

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
