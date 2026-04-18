.PHONY: build run clean test race lint docker-build docker-up docker-qa docker-live-qa docker-down migrate tts-latency-evidence tts-latency-verify help

# 변수
BINARY_NAME=poolbot
GO_FILES=$(shell find . -name '*.go' -type f)
GO_PACKAGES=./cmd/... ./internal/...
DOCKER_COMPOSE=docker compose
PYTHON ?= python3

# 기본 타겟
all: build

# 빌드
build:
	@echo "Building $(BINARY_NAME)..."
	@CGO_ENABLED=1 go build -o $(BINARY_NAME) ./cmd/poolbot
	@echo "Build complete: $(BINARY_NAME)"

# 실행
run: build
	@echo "Running $(BINARY_NAME)..."
	@./$(BINARY_NAME)

# 정리
clean:
	@echo "Cleaning..."
	@rm -f $(BINARY_NAME)
	@echo "Clean complete"

# 테스트
test:
	@echo "Running tests..."
	@go test -v $(GO_PACKAGES)

# Race 테스트
race:
	@echo "Running race detector..."
	@go test -race $(GO_PACKAGES)

# TTS latency evidence
tts-latency-evidence:
	@echo "Generating TTS latency and edge streaming evidence..."
	@$(PYTHON) scripts/tts_latency_task11.py --generate-only
	@echo "TTS latency and edge streaming evidence generated"

tts-latency-verify:
	@echo "Generating and verifying TTS latency and edge streaming evidence..."
	@$(PYTHON) -m unittest scripts.test_tts_latency_task11
	@$(PYTHON) scripts/tts_latency_task11.py
	@echo "TTS latency and edge streaming verification complete"

# Lint
lint:
	@echo "Running linter..."
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run $(GO_PACKAGES); \
	else \
		echo "golangci-lint not installed. Install with: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.11.3"; \
		exit 1; \
	fi

# Docker 빌드
docker-build:
	@echo "Building Docker image..."
	@$(DOCKER_COMPOSE) build

# Docker 실행
docker-up:
	@echo "Starting Docker containers..."
	@$(DOCKER_COMPOSE) up -d poolbot_postgresql poolbot_tts
	@echo "Waiting for TTS server liveness..."
	@for attempt in $$(seq 1 120); do \
		if $(DOCKER_COMPOSE) exec -T poolbot_tts python -c "import sys, urllib.request; sys.exit(0) if urllib.request.urlopen('http://localhost:8080/healthz', timeout=5).status == 200 else sys.exit(1)" >/dev/null 2>&1; then \
			break; \
		fi; \
		if [ $$attempt -eq 120 ]; then \
			echo "TTS server did not become live in time"; \
			exit 1; \
		fi; \
		sleep 2; \
	done
	@$(DOCKER_COMPOSE) up -d poolbot
	@echo "Containers started. Use 'make docker-logs' to view logs"

# Docker 검증 (Runtime QA)
docker-qa:
	@echo "Running runtime QA (CI-equivalent checks)..."
	@$(DOCKER_COMPOSE) exec -T poolbot_tts python /app/test_readyz_unit.py
	@$(DOCKER_COMPOSE) exec -T poolbot_tts python -m unittest discover -s /app -p 'test_app.py'
	@$(DOCKER_COMPOSE) exec -T poolbot_tts python -m unittest discover -s /app -p 'test_streaming_unit.py'
	@echo "Verifying libopus..."
	@$(DOCKER_COMPOSE) run --rm poolbot ffmpeg -hide_banner -encoders | grep libopus
	@echo "Runtime QA complete"

docker-live-qa:
	@echo "Running manual live synth smoke check..."
	@$(DOCKER_COMPOSE) exec -T poolbot_tts python /app/test_app.py
	@echo "Manual live synth smoke check complete"

# Docker 중지
docker-down:
	@echo "Stopping Docker containers..."
	@$(DOCKER_COMPOSE) down

# Docker 로그
docker-logs:
	@$(DOCKER_COMPOSE) logs -f


# 의존성 다운로드
deps:
	@echo "Downloading dependencies..."
	@go mod download
	@echo "Dependencies downloaded"

# 의존성 정리
tidy:
	@echo "Tidying dependencies..."
	@go mod tidy
	@echo "Dependencies tidied"

# 도움말
help:
	@echo "Available targets:"
	@echo "  make build        - Build the application"
	@echo "  make run          - Build and run the application"
	@echo "  make clean        - Clean build artifacts and database"
	@echo "  make test         - Run tests"
	@echo "  make race         - Run tests with race detector"
	@echo "  make tts-latency-evidence - Generate Task 5/11 TTS evidence artifacts"
	@echo "  make tts-latency-verify - Generate and verify Task 5/11 TTS evidence/gates"
	@echo "  make lint         - Run golangci-lint"
	@echo "  make docker-build - Build Docker image"
	@echo "  make docker-up    - Start Docker containers"
	@echo "  make docker-qa    - Run CI-equivalent Docker runtime QA"
	@echo "  make docker-live-qa - Run manual live synth smoke check"
	@echo "  make docker-down  - Stop Docker containers"
	@echo "  make docker-logs  - View Docker logs"
	@echo "  make deps         - Download dependencies"
	@echo "  make tidy         - Tidy dependencies"
	@echo "  make help         - Show this help message"
