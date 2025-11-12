# PoolBot - 디스코드 채널 관리 봇

PoolBot은 디스코드 채널에서 오래된 메시지를 자동으로 정리해주는 봇입니다. 특정 시간 간격으로 메시지를 자동 삭제하거나, 특정 기간 이전의 메시지를 일괄 삭제하는 기능을 제공합니다. 또한 TTS(Text-to-Speech) 기능 추가를 준비 중입니다.

## 주요 기능

### 메시지 삭제 기능
- **주기적 메시지 삭제**: 설정한 시간 간격으로 채널의 메시지를 자동으로 정리
- **즉시 메시지 삭제**: 특정 기간 이전의 메시지를 즉시 삭제
- **다양한 시간 단위 지원**: 초, 분, 시간, 일 단위로 설정 가능
- **채널별 개별 설정**: 각 채널마다 다른 설정으로 운영 가능

### TTS (Text-to-Speech) 기능
- **TTS 채널 설정**: 특정 채널에서 TTS 기능 활성화 (관리자 전용)
- **음성 채널 자동 연결**: TTS 채널 설정 시 자동으로 음성 채널에 참여
- **개인별 목소리 설정**: 사용자마다 자신의 목소리 선택 가능 (남자1/남자2/여자1/여자2)
- **실시간 음성 변환**: ElevenLabs API를 통한 고품질 TTS 엔진 통합
- **Websocket 스트리밍**: Opus 포맷으로 낮은 지연시간의 실시간 음성 스트리밍 (Pure Go)

## 설치 및 실행 방법

### 사전 요구사항

- Go 1.25.3+
- Docker & Docker Compose (권장)
- PostgreSQL 16+ (로컬 실행 시)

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

**보안을 위해 무작위 데이터베이스 비밀번호를 생성하세요:**

```bash
# 무작위 비밀번호 생성 (32자)
openssl rand -base64 32

# 또는 한 번에 .env 파일에 설정
echo "DATABASE_PASSWORD=$(openssl rand -base64 32)" >> .env
```

그런 다음 `.env` 파일을 열어 디스코드 봇 토큰과 생성된 비밀번호를 포함한 PostgreSQL 연결 정보를 입력하세요:

```env
# Discord Bot Token
DISCORD_TOKEN=your_discord_bot_token_here

# PostgreSQL Database Configuration
DATABASE_HOST=poolbot_postgresql  # Docker 사용 시
DATABASE_PORT=5432
DATABASE_USER=poolbot
DATABASE_PASSWORD=<생성된 무작위 비밀번호를 여기에 입력>
DATABASE_NAME=poolbot
DATABASE_SSLMODE=disable

# Application Configuration
LOG_LEVEL=info
TZ=Asia/Seoul

# ElevenLabs TTS Configuration
ELEVENLABS_API_KEY=your_elevenlabs_api_key_here
```

**ElevenLabs API Key 발급 방법:**
1. [ElevenLabs](https://elevenlabs.io/)에 가입합니다.
2. Dashboard에서 API Key를 생성합니다.
3. 생성된 API Key를 `.env` 파일의 `ELEVENLABS_API_KEY`에 입력합니다.

**참고:**
- poolbot과 poolbot_postgresql 컨테이너는 격리된 Docker 네트워크에서만 통신하므로, 같은 비밀번호를 두 컨테이너 모두에 설정하면 됩니다.
- `DATABASE_SSLMODE=disable`는 Docker 환경에서 권장됩니다. 두 컨테이너가 격리된 브리지 네트워크 내에서만 통신하므로 SSL 암호화가 불필요하며, 오히려 성능 오버헤드만 추가됩니다.
- 외부 PostgreSQL 서버(AWS RDS, Google Cloud SQL 등)를 사용하는 경우에만 `DATABASE_SSLMODE=require`로 변경하세요.

### 3-A. Docker를 사용한 실행 (권장)

Docker Compose를 사용하면 PostgreSQL과 봇이 자동으로 설정됩니다:

```bash
# Build and start (PostgreSQL + PoolBot)
docker-compose up -d

# View logs
docker-compose logs -f poolbot

# View PostgreSQL logs
docker-compose logs -f poolbot_postgresql

# Stop all containers
docker-compose down

# Stop and remove volumes (데이터 삭제 주의!)
docker-compose down -v
```

**Docker Compose 실행 흐름:**
1. `poolbot_postgresql` 컨테이너 시작 (PostgreSQL 16 Alpine)
2. PostgreSQL 헬스체크 대기 (최대 50초)
3. `poolbot` 컨테이너 시작
4. 데이터베이스 연결 및 마이그레이션 자동 실행
5. Discord 봇 시작

### 3-B. 로컬에서 직접 실행

로컬 PostgreSQL 서버가 필요합니다:

```bash
# PostgreSQL 서버 시작 (macOS 예시)
brew services start postgresql@16

# 데이터베이스 생성
createdb poolbot

# 환경 변수 수정 (.env)
DATABASE_HOST=localhost
DATABASE_PORT=5432
DATABASE_USER=your_username
DATABASE_PASSWORD=your_password
DATABASE_NAME=poolbot

# 의존성 설치 및 빌드
go mod download
go build -o poolbot ./cmd/poolbot

# 봇 실행
./poolbot
```

### 4. 봇 상태 확인

```bash
# Docker 컨테이너 상태 확인
docker-compose ps

# PoolBot 로그 확인
docker-compose logs -f poolbot

# PostgreSQL 연결 확인
docker exec poolbot_postgresql pg_isready -U poolbot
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

## PostgreSQL 데이터베이스 관리

### 터미널에서 PostgreSQL 접근하기

**Docker 컨테이너 내부에서 psql 실행:**
```bash
# PostgreSQL 컨테이너에 접속
docker exec -it poolbot_postgresql psql -U poolbot -d poolbot
```

**자주 사용하는 psql 명령어:**
```sql
-- 데이터베이스 목록 보기
\l

-- 테이블 목록 보기
\dt

-- 특정 테이블 스키마 보기
\d channels
\d tts_channels
\d tts_user_voices

-- 적용된 마이그레이션 확인
SELECT * FROM schema_migrations;

-- 채널 설정 조회
SELECT * FROM channels;

-- TTS 설정 조회
SELECT * FROM tts_channels;
SELECT * FROM tts_user_voices;

-- psql 종료
\q
```

**터미널에서 직접 쿼리 실행:**
```bash
# 테이블 목록 조회
docker exec poolbot_postgresql psql -U poolbot -d poolbot -c "\dt"

# 채널 설정 조회
docker exec poolbot_postgresql psql -U poolbot -d poolbot -c "SELECT * FROM channels;"

# 마이그레이션 상태 확인
docker exec poolbot_postgresql psql -U poolbot -d poolbot -c "SELECT * FROM schema_migrations;"
```

### 데이터베이스 백업 및 복원

**백업:**
```bash
# 전체 데이터베이스 백업
docker exec poolbot_postgresql pg_dump -U poolbot poolbot > backup.sql

# 특정 테이블만 백업
docker exec poolbot_postgresql pg_dump -U poolbot -t channels poolbot > channels_backup.sql
```

**복원:**
```bash
# 백업 파일로부터 복원
docker exec -i poolbot_postgresql psql -U poolbot -d poolbot < backup.sql
```

### 데이터베이스 초기화

```bash
# 컨테이너와 볼륨 모두 삭제 (데이터 완전 삭제)
docker-compose down -v

# 다시 시작 (새로운 데이터베이스)
docker-compose up -d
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

### 🔊 TTS 명령어

**TTS 채널 설정 (관리자 전용):**
```
/풀봇 tts 채널 채널:[채널 선택]
```
특정 텍스트 채널에서 TTS 기능을 활성화합니다. 이 명령어를 실행할 때는 반드시 **음성 채널에 먼저 접속**해 있어야 합니다. 봇이 자동으로 당신이 있는 음성 채널에 참여합니다.

**TTS 목소리 설정 (모든 사용자):**
```
/풀봇 tts 목소리 선택:[남자1/남자2/여자1/여자2]
```
자신의 메시지가 읽힐 때 사용할 목소리를 선택합니다.

**사용 예시:**
```
1. 먼저 음성 채널에 접속합니다
2. /풀봇 tts 채널 채널:#general
3. /풀봇 tts 목소리 선택:남자1
4. #general 채널에 메시지를 입력하면 음성으로 읽힙니다
```

**목소리 옵션:**
- **남자1 (Adam)**: ElevenLabs의 Adam 목소리
- **남자2 (Arnold)**: ElevenLabs의 Arnold 목소리
- **여자1 (Bella)**: ElevenLabs의 Bella 목소리
- **여자2 (Rachel)**: ElevenLabs의 Rachel 목소리

> **참고**: TTS 기능을 사용하려면 `.env` 파일에 유효한 `ELEVENLABS_API_KEY`가 설정되어 있어야 합니다.


## 기술 스택

- **언어**: Go 1.25.3+ (Pure Go, CGO 불필요)
- **Discord 라이브러리**: discordgo v0.29.0
- **데이터베이스**: PostgreSQL 16 (pgx/v5 드라이버)
- **TTS 엔진**: ElevenLabs API (Opus @ 48kHz websocket 스트리밍)
- **Websocket**: gorilla/websocket v1.5.3
- **오디오 포맷**: Opus 64kbps (Discord 네이티브 지원, 인코딩 불필요)
- **로깅**: logrus v1.9.3 + lumberjack (자동 로그 로테이션)
- **환경변수**: godotenv v1.5.1
- **컨테이너**: Docker & Docker Compose (Multi-stage build)

### 아키텍처

```
┌────────────────────────────────────────┐
│        Docker Compose Network          │
│         (poolbot_network)              │
│                                        │
│  ┌──────────────┐    ┌──────────────┐  │
│  │   PoolBot    │    │ PostgreSQL   │  │
│  │  Container   │    │   16-Alpine  │  │
│  │              │    │              │  │
│  │ - Discord    │───→│ - Port: 5432 │  │
│  │   Bot Logic  │    │ - User:      │  │
│  │ - Message    │    │   poolbot    │  │
│  │   Cleanup    │    │ - DB:        │  │
│  │ - TTS (Dev)  │    │   poolbot    │  │
│  └──────────────┘    └──────────────┘  │
│         ↓                   ↓          │
│      ./logs          ./data/postgres   │
└────────────────────────────────────────┘
```

**데이터베이스 스키마:**
- `channels`: 채널별 자동 삭제 설정
- `tts_channels`: TTS 활성화 채널 목록
- `tts_user_voices`: 사용자별 TTS 목소리 설정
- `schema_migrations`: 적용된 마이그레이션 추적

## 주요 작동 설명

### 데이터베이스 마이그레이션 (PostgreSQL)
- **Docker 네트워크**: PostgreSQL 전용 컨테이너와 자동 연결 설정
- **헬스체크 기반 시작**: PostgreSQL 준비 완료 후 봇 자동 시작
- **자동 마이그레이션**: 스키마 버전 관리 및 자동 적용

### 동시성 안정성
- context.Context 기반 cleanup task 관리로 race condition 제거
- 타이머 drain 처리로 경합 조건 방지
- 최소 락 범위로 성능 최적화
- PostgreSQL 연결 풀링으로 동시 쿼리 처리

### 로깅 및 리소스 관리
- lumberjack을 통한 자동 로그 로테이션 (100MB, 3 백업, 7일 보관)
- 파일 핸들 정리 및 graceful shutdown
- PostgreSQL 연결 풀 관리 (최대 25개 연결, 유휴 5개)

### 시간 일관성
- UTC 기반 데이터 저장으로 타임존 문제 해결
- PostgreSQL TIMESTAMP 타입 사용
- 표시 시에만 설정된 timezone 변환

### 에러 처리 및 회복력
- Discord API 실패 시 자동 재시도 (1회)
- Bulk delete 실패 시 개별 삭제 자동 폴백
- 데이터베이스 연결 실패 시 명확한 에러 메시지

### Docker 최적화
- Go 멀티스테이지 빌드로 이미지 크기 최소화
- Healthcheck 지원 (PostgreSQL 및 PoolBot)
- 비루트 사용자 실행 (보안)
- 네트워크 격리 및 서비스 간 자동 연결

## 트러블슈팅

### PostgreSQL 연결 실패

**증상:** `failed to ping database` 에러

**해결 방법:**
```bash
# PostgreSQL 컨테이너 상태 확인
docker-compose ps

# PostgreSQL 로그 확인
docker-compose logs poolbot_postgresql

# PostgreSQL 헬스체크 확인
docker exec poolbot_postgresql pg_isready -U poolbot

# 컨테이너 재시작
docker-compose restart poolbot_postgresql
docker-compose restart poolbot
```

### 마이그레이션 실패

**증상:** `failed to execute migration` 에러

**해결 방법:**
```bash
# 마이그레이션 상태 확인
docker exec poolbot_postgresql psql -U poolbot -d poolbot -c "SELECT * FROM schema_migrations;"

# 마이그레이션 수동 적용이 필요한 경우, 데이터베이스 초기화
docker-compose down -v
docker-compose up -d
```

### 봇이 Discord에 연결되지 않음

**증상:** `Failed to create bot` 또는 연결 타임아웃

**해결 방법:**
```bash
# .env 파일의 DISCORD_TOKEN 확인
cat .env | grep DISCORD_TOKEN

# 봇 로그 확인
docker-compose logs poolbot

# 네트워크 연결 확인
docker network inspect poolbot_poolbot_network
```

### 데이터베이스 권한 문제

**증상:** `permission denied` 에러

**해결 방법:**
```bash
# 데이터 디렉토리 권한 확인
ls -la data/

# 권한 수정 (필요한 경우)
sudo chown -R $USER:$USER data/postgres

# 컨테이너 재시작
docker-compose down
docker-compose up -d
```

### 포트 충돌

**증상:** `port is already allocated` 에러

**해결 방법:**
```bash
# 5432 포트 사용 중인 프로세스 확인 (macOS/Linux)
lsof -i :5432

# 기존 PostgreSQL 서비스 중지
brew services stop postgresql

# 또는 docker-compose.yml에서 포트 변경
# ports:
#   - "5433:5432"
```

## 프로젝트 구조

```
poolbot/
├── cmd/
│   └── poolbot/
│       └── main.go              # 애플리케이션 진입점
├── internal/
│   ├── bot/
│   │   ├── bot.go              # Discord 봇 로직
│   │   ├── commands.go         # 슬래시 커맨드 핸들러
│   │   ├── cleanup.go          # 메시지 정리 작업
│   │   └── constants.go        # 상수 정의
│   ├── tts/
│   │   ├── elevenlabs.go       # ElevenLabs Websocket 클라이언트
│   │   └── service.go          # TTS 서비스 관리
│   ├── config/
│   │   └── config.go           # 환경 변수 로딩
│   ├── database/
│   │   ├── database.go         # DB 연결 및 마이그레이션
│   │   ├── repository.go       # 쿼리 메서드
│   │   └── migrations/
│   │       ├── 001_initial_schema.sql
│   │       └── 002_add_tts_tables.sql
│   ├── models/
│   │   ├── channel.go          # 채널 모델
│   │   └── tts.go             # TTS 모델
│   ├── logger/
│   │   └── logger.go          # 로깅 설정
│   └── errors/                 # 커스텀 에러 타입
├── data/
│   └── postgres/              # PostgreSQL 데이터 (Docker 볼륨)
├── logs/
│   └── poolbot.log           # 애플리케이션 로그
├── docker-compose.yml        # Docker Compose 설정
├── Dockerfile               # 멀티스테이지 빌드
├── .env                     # 환경 변수 (gitignore)
├── go.mod                   # Go 모듈 정의
└── README.md               # 이 문서
```
