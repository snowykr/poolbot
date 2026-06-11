# Build stage
FROM golang:1.25.9-trixie AS builder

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
ARG LIBDAVE_RELEASE_TAG=v1.1.0/cpp
ARG LIBDAVE_LINUX_X64_BORINGSSL_SHA256=33157b8cbadcdd3c6cb4df3be18e8bbe7b86e3c65d57d0f1bc9dadc62a768d6a
ARG LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256=fc119512aefac9cb7652634c16ecb0833a3c4bf91d87b9ec8d6acda03d454349
ARG LIBDAVE_FORCE_BUILD=

COPY scripts/install_libdave.sh scripts/install_libdave.sh
RUN GODAVE_INSTALLER_COMMIT="${GODAVE_INSTALLER_COMMIT}" \
    GODAVE_INSTALLER_SHA256="${GODAVE_INSTALLER_SHA256}" \
    LIBDAVE_COMMIT="${LIBDAVE_COMMIT}" \
    LIBDAVE_RELEASE_TAG="${LIBDAVE_RELEASE_TAG}" \
    LIBDAVE_LINUX_X64_BORINGSSL_SHA256="${LIBDAVE_LINUX_X64_BORINGSSL_SHA256}" \
    LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256="${LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256}" \
    LIBDAVE_FORCE_BUILD="${LIBDAVE_FORCE_BUILD}" \
    SHELL=/bin/bash \
    sh -c 'if [ -n "${LIBDAVE_FORCE_BUILD}" ]; then FORCE_BUILD=1 scripts/install_libdave.sh; else scripts/install_libdave.sh; fi'

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build with CGO enabled for libdave-backed DAVE voice support
RUN CGO_ENABLED=1 GOOS=linux go build -o poolbot ./cmd/poolbot

# Runtime stage
FROM debian:trixie-slim

WORKDIR /app

ARG YTDLP_PYPI_VERSION=2026.3.17
ARG YTDLP_PYPI_SHA256=32992db94303a8a5d211a183f2174834fe7f8c29d83ed2e7a324eae97a8f26d8
COPY --from=ghcr.io/astral-sh/uv:0.10.7 /uv /uvx /usr/local/bin/
ENV PATH="/opt/yt-dlp/bin:$PATH"



RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates ffmpeg libstdc++6 python3 && \
    uv venv /opt/yt-dlp --python /usr/bin/python3 && \
    printf 'yt-dlp==%s --hash=sha256:%s\n' "${YTDLP_PYPI_VERSION}" "${YTDLP_PYPI_SHA256}" > /tmp/yt-dlp-requirements.txt && \
    uv pip install --python /opt/yt-dlp/bin/python --no-cache --no-deps --require-hashes -r /tmp/yt-dlp-requirements.txt && \
    rm -f /tmp/yt-dlp-requirements.txt && \
    yt-dlp --version && \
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
