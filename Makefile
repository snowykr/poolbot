.PHONY: all build run clean test race lint docker-build docker-build-source docker-up docker-qa docker-live-qa docker-down docker-logs migrate-legacy-db migrate-legacy-db-verify deps native-deps native-deps-verify tidy tts-latency-evidence tts-latency-verify tts-discord-e2e help

BINARY_NAME=poolbot
GO_PACKAGES=./cmd/... ./internal/...
DOCKER_COMPOSE=docker compose
PYTHON ?= python3
BACKUP_DIR ?= $(HOME)/poolbot-backups
LEGACY_DATA_DIR ?= $(CURDIR)/data/postgres
START_AFTER_MIGRATE ?= 0
ALLOW_TARGET_OVERWRITE ?= 0

LOCAL_PREFIX ?= $(HOME)/.local
LIBDAVE_COMMIT ?= d6874165b9a7c8d2cc59712c7aceaa8dffb189b4
LIBDAVE_RELEASE_TAG ?= v1.1.0/cpp
LIBDAVE_LINUX_X64_BORINGSSL_SHA256 ?= 33157b8cbadcdd3c6cb4df3be18e8bbe7b86e3c65d57d0f1bc9dadc62a768d6a
LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256 ?= fc119512aefac9cb7652634c16ecb0833a3c4bf91d87b9ec8d6acda03d454349
GODAVE_INSTALLER_COMMIT ?= 511eb1ead91982515227cf7a848610ea72312168
GODAVE_INSTALLER_SHA256 ?= 5f6e3021612a3e769d5118875e5d4b5bf6d5e26e10e5e69dfe53ccbb87e987bb
LIBDAVE_PKG_CONFIG_PATH := $(LOCAL_PREFIX)/lib/pkgconfig
LIBDAVE_LIBRARY_PATH := $(LOCAL_PREFIX)/lib
export PKG_CONFIG_PATH := $(LIBDAVE_PKG_CONFIG_PATH)$(if $(PKG_CONFIG_PATH),:$(PKG_CONFIG_PATH))
export LD_LIBRARY_PATH := $(LIBDAVE_LIBRARY_PATH)$(if $(LD_LIBRARY_PATH),:$(LD_LIBRARY_PATH))
export DYLD_LIBRARY_PATH := $(LIBDAVE_LIBRARY_PATH)$(if $(DYLD_LIBRARY_PATH),:$(DYLD_LIBRARY_PATH))

all: build

build:
	@echo "Building $(BINARY_NAME)..."
	@CGO_ENABLED=1 go build -o $(BINARY_NAME) ./cmd/poolbot
	@echo "Build complete: $(BINARY_NAME)"

run: build
	@echo "Running $(BINARY_NAME)..."
	@./$(BINARY_NAME)

clean:
	@echo "Cleaning..."
	@rm -f $(BINARY_NAME)
	@echo "Clean complete"

test:
	@echo "Running tests..."
	@go test -v $(GO_PACKAGES)

race:
	@echo "Running race detector..."
	@go test -race $(GO_PACKAGES)

tts-latency-evidence:
	@echo "Generating TTS latency harness evidence..."
	@$(PYTHON) scripts/tts_latency_harness_verification.py --generate-only
	@echo "TTS latency harness evidence generated"

tts-latency-verify:
	@echo "Generating TTS latency harness evidence and verifying Task 7-10 gates..."
	@$(PYTHON) -m unittest scripts.test_tts_latency_harness_verification
	@$(PYTHON) scripts/tts_latency_harness_verification.py
	@echo "TTS latency harness evidence and Task 7-10 gate verification complete"

tts-discord-e2e:
	@echo "Running live Discord voice E2E probe..."
	@go run ./cmd/tts-discord-e2e
	@echo "Live Discord voice E2E probe complete"

lint:
	@echo "Running linter..."
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run $(GO_PACKAGES); \
	else \
		echo "golangci-lint not installed. Install with: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0"; \
		exit 1; \
	fi

docker-build:
	@echo "Building Docker image..."
	@$(DOCKER_COMPOSE) build

docker-build-source:
	@echo "Building PoolBot Docker image with source-built libdave..."
	@$(DOCKER_COMPOSE) build --build-arg LIBDAVE_FORCE_BUILD=1 poolbot

docker-up:
	@echo "Starting Docker containers..."
	@$(DOCKER_COMPOSE) up -d --wait --wait-timeout 240 poolbot_postgresql poolbot_tts
	@$(DOCKER_COMPOSE) up -d poolbot
	@echo "Containers started. Use 'make docker-logs' to view logs"

docker-qa:
	@echo "Running runtime QA (CI-equivalent checks)..."
	@$(DOCKER_COMPOSE) exec -T poolbot_tts python -m unittest discover -s /app -p 'test_*.py'
	@echo "Verifying libopus..."
	@$(DOCKER_COMPOSE) run --rm poolbot ffmpeg -hide_banner -encoders | grep libopus
	@echo "Runtime QA complete"

docker-live-qa:
	@echo "Running manual live synth smoke check..."
	@$(DOCKER_COMPOSE) exec -T poolbot_tts python /app/test_app.py
	@echo "Manual live synth smoke check complete"

docker-down:
	@echo "Stopping Docker containers..."
	@$(DOCKER_COMPOSE) down

migrate-legacy-db:
	@echo "Migrating legacy bind-mount PostgreSQL data into the named-volume target..."
	@BACKUP_DIR="$(BACKUP_DIR)" LEGACY_DATA_DIR="$(LEGACY_DATA_DIR)" START_AFTER_MIGRATE="$(START_AFTER_MIGRATE)" ALLOW_TARGET_OVERWRITE="$(ALLOW_TARGET_OVERWRITE)" $(PYTHON) scripts/migrate_legacy_db.py
	@echo "Legacy DB migration workflow complete"

migrate-legacy-db-verify:
	@echo "Running legacy DB migration workflow regression checks..."
	@$(PYTHON) -m unittest scripts.test_migrate_legacy_db scripts.test_migrate_legacy_db_gate_order
	@echo "Legacy DB migration workflow regression checks passed"

docker-logs:
	@$(DOCKER_COMPOSE) logs -f

native-deps:
	@echo "Installing native dependencies..."
	@LOCAL_PREFIX=$(LOCAL_PREFIX) LIBDAVE_COMMIT=$(LIBDAVE_COMMIT) LIBDAVE_RELEASE_TAG=$(LIBDAVE_RELEASE_TAG) LIBDAVE_LINUX_X64_BORINGSSL_SHA256=$(LIBDAVE_LINUX_X64_BORINGSSL_SHA256) LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256=$(LIBDAVE_LINUX_ARM64_BORINGSSL_SHA256) GODAVE_INSTALLER_COMMIT=$(GODAVE_INSTALLER_COMMIT) GODAVE_INSTALLER_SHA256=$(GODAVE_INSTALLER_SHA256) scripts/install_libdave.sh
	@echo "Native dependencies installed"

native-deps-verify:
	@echo "Verifying native dependency setup wiring..."
	@$(PYTHON) -m unittest scripts.test_native_dependency_setup scripts.test_install_libdave_extraction
	@echo "Native dependency setup wiring verified"

deps: native-deps
	@echo "Downloading Go dependencies..."
	@go mod download
	@echo "Dependencies downloaded"

tidy:
	@echo "Tidying dependencies..."
	@go mod tidy
	@echo "Dependencies tidied"

help:
	@echo "Available targets:"
	@echo "  make build        - Build the application"
	@echo "  make run          - Build and run the application"
	@echo "  make clean        - Remove the built binary"
	@echo "  make test         - Run tests"
	@echo "  make race         - Run tests with race detector"
	@echo "  make tts-latency-evidence - Generate TTS latency harness evidence artifacts"
	@echo "  make tts-latency-verify - Generate TTS latency harness evidence and verify Task 7-10 gates"
	@echo "  make tts-discord-e2e - Run live two-bot Discord voice E2E probe"
	@echo "  make lint         - Run golangci-lint"
	@echo "  make docker-build - Build Docker image"
	@echo "  make docker-build-source - Build PoolBot image with source-built libdave"
	@echo "  make docker-up    - Start Docker containers"
	@echo "  make migrate-legacy-db - Safely migrate legacy ./data/postgres into the current named-volume DB"
	@echo "  make migrate-legacy-db-verify - Run regression checks for the legacy DB migration workflow"
	@echo "  make docker-qa    - Run CI-equivalent Docker runtime QA"
	@echo "  make docker-live-qa - Run manual live synth smoke check"
	@echo "  make docker-down  - Stop Docker containers"
	@echo "  make docker-logs  - View Docker logs"
	@echo "  make deps         - Install libdave and download Go dependencies"
	@echo "  make native-deps  - Install/check native libdave dependency"
	@echo "  make native-deps-verify - Run native dependency setup regression checks"
	@echo "  make tidy         - Tidy dependencies"
	@echo "  make help         - Show this help message"
