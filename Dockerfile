# Build stage
FROM golang:1.26.10-trixie AS builder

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
FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0

WORKDIR /app

ARG YTDLP_PYPI_VERSION=2026.12.6
ARG YTDLP_PYPI_SHA256=68889fa4cd4a5fc89487cd0c53bb7e33ec1ec8213df249604a6a6bb7adde1992
ARG DENO_VERSION=2.9.8
ARG DENO_LINUX_X64_SHA256=e890975bc2549807bbcc0b584ffafda72cc7c93349dd99c80483dd784f6c4609
ARG DENO_LINUX_ARM64_SHA256=d49596c20b9788cf8f5d8ddf644103d4bde56ed239753f0bdb92ba9361d51905
COPY --from=ghcr.io/astral-sh/uv:0.13.13@sha256:b22461f453ec935bce4a4c3f81f6a0b108868936a28d19ba268187a561bb27af /uv /uvx /usr/local/bin/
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
