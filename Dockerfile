# Build stage
FROM golang:1.26.11-trixie AS builder

WORKDIR /build

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        cmake \
        curl \
        ffmpeg \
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

ARG GODAVE_INSTALLER_COMMIT=511eb1ead91982515227cf7a848610ea72312168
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

ARG YTDLP_PYPI_VERSION=2026.8.19
ARG YTDLP_PYPI_SHA256=1d57897e94c6665a0a6f9bc54b34e584284e32c034ffab3a7df25d8f7b24eedf
ARG DENO_VERSION=2.5.6
ARG DENO_LINUX_X64_SHA256=fd4f6abc1b6a134fa9a4dba56519f1631f44c88e04e4e3e9a8ff5975dfa66e1a
ARG DENO_LINUX_ARM64_SHA256=f5e60ae3dfceb61e5e5a41f22129e40a8bc17f6393b59e75d7ca19ceef32d824
COPY --from=ghcr.io/astral-sh/uv:0.10.7 /uv /uvx /usr/local/bin/
ENV PATH="/opt/yt-dlp/bin:$PATH"



RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl ffmpeg libstdc++6 python3 unzip && \
    case "$(dpkg --print-architecture)" in \
        amd64) DENO_TARGET="x86_64-unknown-linux-gnu"; DENO_SHA256="${DENO_LINUX_X64_SHA256}" ;; \
        arm64) DENO_TARGET="aarch64-unknown-linux-gnu"; DENO_SHA256="${DENO_LINUX_ARM64_SHA256}" ;; \
        *) echo "unsupported Deno architecture: $(dpkg --print-architecture)" >&2; exit 1 ;; \
    esac && \
    curl -fsSL "https://github.com/denoland/deno/releases/download/v${DENO_VERSION}/deno-${DENO_TARGET}.zip" -o /tmp/deno.zip && \
    echo "${DENO_SHA256}  /tmp/deno.zip" | sha256sum -c - && \
    unzip -q /tmp/deno.zip -d /usr/local/bin && \
    rm -f /tmp/deno.zip && \
    deno --version && \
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
