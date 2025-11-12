# PoolBot - 디스코드 채널 관리 봇

PoolBot은 디스코드 채널에서 오래된 메시지를 자동으로 정리해주는 봇입니다. 특정 시간 간격으로 메시지를 자동 삭제하거나, 특정 기간 이전의 메시지를 일괄 삭제하는 기능을 제공합니다. 또한 TTS(Text-to-Speech) 기능 추가를 준비 중입니다.

## 주요 기능

### 메시지 삭제 기능
- **주기적 메시지 삭제**: 설정한 시간 간격으로 채널의 메시지를 자동으로 정리
- **즉시 메시지 삭제**: 특정 기간 이전의 메시지를 즉시 삭제
- **다양한 시간 단위 지원**: 초, 분, 시간, 일 단위로 설정 가능
- **채널별 개별 설정**: 각 채널마다 다른 설정으로 운영 가능

### TTS (Text-to-Speech) 기능 ⚠️ 개발 중
- **TTS 채널 설정**: 특정 채널에서 TTS 기능 활성화 (관리자 전용)
- **개인별 목소리 설정**: 사용자마다 자신의 목소리 선택 가능 (남자1/남자2/여자1/여자2)
- 향후 TTS 엔진 통합 예정

## 설치 및 실행 방법

### 사전 요구사항

- Go 1.25.3+
- Docker & Docker Compose (선택사항)

### 1. 저장소 클론

```bash
git clone https://github.com/yourusername/poolbot.git
cd poolbot
```

### 2. 환경 변수 설정

`.env.example` 파일을 복사하여 `.env` 파일을 생성하세요:

```bash
cp .env.example .env
```

그런 다음 `.env` 파일을 열어 디스코드 봇 토큰을 입력하세요:

```env
DISCORD_TOKEN=your_discord_bot_token_here
DATABASE_PATH=./data/poolbot.db
LOG_LEVEL=info
TZ=Asia/Seoul
```

### 3. 의존성 설치 및 빌드

```bash
# Using Makefile (recommended)
make build

# Or manually
go mod download
CGO_ENABLED=1 go build -o poolbot ./cmd/poolbot
```

### 4. 봇 실행

```bash
# Direct execution
./poolbot

# Using Makefile
make run
```

### Docker를 사용한 실행 (권장)

```bash
# Build and start
docker-compose up -d

# View logs
docker-compose logs -f

# Stop
docker-compose down
```

**Makefile 명령어:**
```bash
make build        # Build the application
make run          # Build and run
make test         # Run tests
make race         # Run tests with race detector
make lint         # Run linter (requires golangci-lint)
make docker-build # Build Docker image
make docker-up    # Start containers
make clean        # Clean build artifacts
make help         # Show all available commands
```

## 사용 방법

1. 디스코드 서버에 봇을 초대합니다.
2. 봇을 사용할 관리자에게 역할을 설정합니다. (`풀봇`, `봇 관리자`, `봇관리자` 역할, 또는 서버 관리자 권한)
3. 디스코드 채널에서 다음 명령어를 사용하세요:

### 📝 메시지 삭제 명령어 (관리자 전용)

**명령어 형식:**
```
/풀봇 삭제 채널:[채널 선택] 옵션:[주기적 삭제/즉시 삭제/상태] 시간:[시간]
```

**옵션 설명:**
- `주기적 삭제`: 설정한 시간 간격으로 메시지를 자동으로 정리 (시간 필드 필수)
- `즉시 삭제`: 특정 기간 이전의 메시지를 즉시 삭제 (시간 필드 선택사항 - 없으면 전체 삭제)
- `상태`: 현재 채널의 설정 상태 확인

**시간 형식:**
- `30초` 또는 `30s`
- `10분` 또는 `10m` 또는 `10` (단위 없으면 분으로 간주)
- `2시간` 또는 `2h`
- `1일` 또는 `1d`
- `끄기` (주기적 삭제 비활성화)
- `전체` 또는 `all` (즉시 삭제에서 모든 메시지 삭제)

**사용 예시:**
```
/풀봇 삭제 채널:#general 옵션:주기적 삭제 시간:30초
/풀봇 삭제 채널:#general 옵션:주기적 삭제 시간:10
/풀봇 삭제 채널:#general 옵션:주기적 삭제 시간:30분
/풀봇 삭제 채널:#general 옵션:즉시 삭제 시간:1일
/풀봇 삭제 채널:#general 옵션:즉시 삭제 시간:전체
/풀봇 삭제 채널:#general 옵션:상태
/풀봇 삭제 채널:#general 옵션:주기적 삭제 시간:끄기
```

### 🔊 TTS 명령어 ⚠️ 개발 중

**TTS 채널 설정 (관리자 전용):**
```
/풀봇 tts 채널 채널:[채널 선택]
```
특정 채널에서 TTS 기능을 활성화합니다.

**TTS 목소리 설정 (모든 사용자):**
```
/풀봇 tts 목소리 선택:[남자1/남자2/여자1/여자2]
```
자신의 메시지가 읽힐 때 사용할 목소리를 선택합니다.

**사용 예시:**
```
/풀봇 tts 채널 채널:#voice-chat
/풀봇 tts 목소리 선택:남자1
/풀봇 tts 목소리 선택:여자2
```

> **참고**: TTS 기능은 현재 개발 중이며, 명령어는 작동하지만 실제 음성 재생 기능은 향후 업데이트에서 추가될 예정입니다.


## 기술 스택

- **언어**: Go 1.25.3+
- **Discord 라이브러리**: discordgo v0.29.0
- **데이터베이스**: SQLite3 with WAL mode
- **로깅**: logrus v1.9.3 + lumberjack (자동 로그 로테이션)
- **환경변수**: godotenv v1.5.1
- **컨테이너**: Docker & Docker Compose (Multi-stage build)

## 주요 개선 사항

### 동시성 안정성
- context.Context 기반 cleanup task 관리로 race condition 제거
- 타이머 drain 처리로 경합 조건 방지
- 최소 락 범위로 성능 최적화

### 로깅 및 리소스 관리
- lumberjack을 통한 자동 로그 로테이션 (100MB, 3 백업, 7일 보관)
- 파일 핸들 정리 및 graceful shutdown

### 시간 일관성
- UTC 기반 데이터 저장으로 타임존 문제 해결
- 표시 시에만 설정된 timezone 변환

### 에러 처리 및 회복력
- Discord API 실패 시 자동 재시도 (1회)
- Bulk delete 실패 시 개별 삭제 자동 폴백

### Docker 최적화
- Go 멀티스테이지 빌드로 이미지 크기 최소화
- Healthcheck 지원
- 비루트 사용자 실행
