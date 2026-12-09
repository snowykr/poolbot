# PoolBot - 디스코드 채널 관리 봇

PoolBot은 디스코드 채널에서 오래된 메시지를 자동으로 정리해주는 봇입니다. 비활성시 삭제나 타이머 삭제로 자동 정리를 설정하고, 필요할 때 즉시 삭제로 과거 메시지를 한 번에 정리할 수 있습니다. 또한 TTS(Text-to-Speech) 설정을 지원합니다.

## 주요 기능

### 메시지 삭제 기능
- **비활성시 삭제**: 마지막 활동 이후 기준 시간이 지나면 메시지를 정리
- **타이머 삭제**: 메시지 보관 시간 기준으로 자동 삭제 (최소 1분)
- **즉시 삭제**: 특정 기간 이전의 메시지를 즉시 삭제
- **채널별 개별 설정**: 채널마다 다른 설정 적용, 자동 삭제 옵션은 채널당 하나만 활성
- **다양한 시간 단위 지원**: 초, 분, 시간, 일 단위로 설정 가능

### TTS (Text-to-Speech) 기능
- **TTS 채널 설정**: 특정 채널에서 TTS 기능 활성화 (서버 관리자 또는 관리자/풀봇/봇/봇 관리자/봇관리자 역할 전용)
- **목소리 설정**: 기본 `edge-female`, `edge-male`, `gtts-ko` 목소리를 선택할 수 있으며, Cartesia가 구성되고 준비된 경우에만 한국어 Cartesia 목소리(`cartesia-haeun`, `cartesia-minji`, `cartesia-taehyun`, `cartesia-jaewon`)도 선택지에 표시됩니다.
- **선택된 TTS 봇 설정**: PoolBot 자신 또는 다른 봇 계정을 활성 TTS 봇으로 선택 가능
- **실제 재생 경로**: PoolBot self 모드에서는 설정된 목소리에 따라 `edge-tts` 또는 `poolbot_tts` 사이드카를 거쳐 `ffmpeg/libopus`로 Discord 음성 채널에 바로 재생합니다.

## Discord 의존성 공지

- 현재 PoolBot의 기본 Discord gateway/backend 및 self TTS 음성 연결 경로는 `disgo` 기반입니다. self TTS 는 `internal/disgovoice` 를 통해 `github.com/disgoorg/disgo/voice` 와 `github.com/disgoorg/godave/golibdave` 로 Discord DAVE/E2EE 세션을 생성합니다.
- `github.com/bwmarrin/discordgo` 의존성은 제거됐고, Discord 이벤트/테스트 seam 은 저장소 내부의 SDK-neutral boundary 모델과 disgo backend 를 사용합니다. production `New(...)` 기본 경로와 E2E probe 기본 backend 는 `disgo` 입니다.
- 이 구성의 목적은 Discord non-stage voice call 의 DAVE/E2EE 요구사항과 `4017: E2EE/DAVE protocol required` 거부에 대응하면서 production TTS voice transport 를 disgo/godave 경로로 수렴시키는 것입니다.

## 설치 및 실행 방법

### 사전 요구사항

- Go 1.26.11+ (`go.mod` 기준)
- CGO가 활성화된 Go toolchain 및 `pkg-config`
- Docker & Docker Compose (권장)
- PostgreSQL 16+ (로컬 실행 시)
- Go 모듈을 다운로드할 수 있는 네트워크 접근
- `make deps` 또는 `make native-deps` 로 설치되는 `libdave` 네이티브 pkg-config 패키지
- 선택 사항: `LOG_LEVEL=debug`, `TTS_SERVER_LOG_LEVEL=debug` 를 함께 사용하면 TTS 정상 경로와 sidecar 상세 로그를 확인할 수 있습니다.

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
MUSIC_DISCORD_TOKEN=your_music_discord_bot_token_here
MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD=3221225472
MUSIC_PLAYBACK_TIMEOUT_GRACE=10m

# PostgreSQL Database Configuration
DATABASE_HOST=poolbot_postgresql  # Docker 사용 시
DATABASE_PORT=5432
DATABASE_USER=poolbot
DATABASE_PASSWORD=<생성된 무작위 비밀번호를 여기에 입력>
DATABASE_NAME=poolbot
DATABASE_SSLMODE=disable

# Application Configuration
LOG_LEVEL=info
TTS_SERVER_LOG_LEVEL=info
TTS_SERVER_ACCESS_LOG=false
TZ=Asia/Seoul

# Cartesia Korean TTS (optional; Docker Compose only)
# Set the key in your untracked root .env. Compose delivers the value only to poolbot_tts.
# CARTESIA_API_KEY=
```

**참고:**
- poolbot과 poolbot_postgresql 컨테이너는 격리된 Docker 네트워크에서만 통신하므로, 같은 비밀번호를 두 컨테이너 모두에 설정하면 됩니다.
- `DATABASE_SSLMODE=disable`는 Docker 환경에서 권장됩니다. 두 컨테이너가 격리된 브리지 네트워크 내에서만 통신하므로 SSL 암호화가 불필요하며, 오히려 성능 오버헤드만 추가됩니다.
- 외부 PostgreSQL 서버(AWS RDS, Google Cloud SQL 등)를 사용하는 경우에만 `DATABASE_SSLMODE=require`로 변경하세요.
- 음악 재생을 TTS와 별도 Discord 봇 계정으로 분리하려면 `MUSIC_DISCORD_TOKEN`에 두 번째 봇 토큰을 설정하세요. 이 값은 `DISCORD_TOKEN`과 같으면 안 됩니다.
- Compose에서 `DISCORD_TOKEN`과 `MUSIC_DISCORD_TOKEN`은 루트 `.env`에 직접 설정하세요. `poolbot`은 이 파일을 서비스의 `env_file`로 읽으므로 같은 이름의 쉘 환경 변수는 파일에 설정된 토큰 값을 덮어쓰지 않습니다.
- Cartesia를 사용하려면 Git으로 추적하지 않는 루트 `.env`에 `CARTESIA_API_KEY`를 설정하세요. Compose는 키 값을 `poolbot_tts`에만 전달하고, `poolbot`에서는 명시적으로 빈 값으로 덮어씁니다. `.env` 파일 자체는 컨테이너에 마운트하지 않습니다. Cartesia 설정 또는 키 교체 뒤에는 `poolbot_tts`와 `poolbot`을 함께 재생성하세요. 키를 커밋하지 마세요.

### 3-A. Docker를 사용한 실행 (권장)

`docker compose`를 사용하면 PostgreSQL, gTTS 및 선택적 Cartesia 합성을 담당하는 TTS 사이드카, PoolBot 런타임을 같은 네트워크에서 실행할 수 있습니다. Edge TTS 합성은 PoolBot 런타임에서 직접 요청합니다.

구성 검증에는 `docker compose config --quiet`를 사용하세요. `--no-interpolate`만 사용하면 서비스의 `env_file`은 여전히 해석되므로 출력에 비밀값이 포함될 수 있습니다.

첫 기동이나 업그레이드 전에 영속 `./logs` 바인드 마운트를 미리 준비하세요. 심볼릭 링크가 아닌 실제 디렉터리여야 하며, 컨테이너에서 봇 사용자(UID 1000) 소유로 보이고 해당 사용자만 쓸 수 있어야 합니다(예: `0755` 또는 `0700`). 기존 로그 파일에 추가할 수 있는 권한만으로는 충분하지 않습니다. 이미 있는 `./logs/.cleanup-topology/`도 봇 소유로 유지하고 권한은 `0700`으로 설정하세요. 처음 기동하기 전에 호스트에서 새 `./logs`와 프로젝트 디렉터리를 포함해 새로 만든 각 디렉터리 및 그 상위 디렉터리 항목을 이미 영속화된 경로까지 동기화하세요. 재기동 시에도 같은 경로를 사용하세요. 컨테이너의 `/app` 동기화는 호스트 쪽 `./logs` 디렉터리 항목을 보존하지 않습니다. 호스트에서 신뢰하지 않는 사용자가 이 경로를 교체할 수 없도록 상위 디렉터리도 보호하세요.

```bash
# .env 준비
cp .env.example .env

# 기존 bind mount(`./data/postgres`) 데이터를 계속 쓸 계획이라면,
# 전환 전에 반드시 논리 백업(pg_dump) 후 새 named volume에 복원하세요.
# 이 경로는 새 Compose 설정에서 자동으로 재사용되지 않습니다.

# 해석된 Compose 구성을 출력하지 않고 검증
docker compose config --quiet

# 런타임 이미지 빌드
docker compose build poolbot poolbot_tts

# libdave 공급망/재현성 감사가 필요할 때만 source build 경로를 명시적으로 사용
# docker compose build --build-arg LIBDAVE_FORCE_BUILD=1 poolbot

# PostgreSQL + TTS 사이드카 먼저 기동
docker compose up -d poolbot_postgresql poolbot_tts

# 사이드카 liveness 확인 (`/healthz` 가 200 이 될 때까지 대기)
docker compose exec -T poolbot_tts python - <<'PY'
import sys, time, urllib.request
deadline = time.time() + 240
url = 'http://localhost:8080/healthz'
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            if resp.status == 200:
                print('tts-server ready')
                sys.exit(0)
    except Exception:
        pass
    time.sleep(2)
print('tts-server not ready before timeout')
sys.exit(1)
PY

# Cartesia voices were newly configured or changed: recreate both services so command
# registration reflects the sidecar's all-or-nothing readiness result.
docker compose up -d --force-recreate poolbot_tts poolbot

# PoolBot 런타임까지 포함해 전체 기동
docker compose up -d

# View logs
docker compose logs -f poolbot

# View TTS sidecar logs
docker compose logs -f poolbot_tts

# Stop all containers
docker compose down

# Stop and remove volumes (데이터 삭제 주의!)
docker compose down -v
```

**Docker Compose 실행 흐름:**
1. `poolbot_postgresql` 컨테이너 시작 (PostgreSQL 16 Alpine)
2. `poolbot_tts` 컨테이너가 `/healthz`(liveness), `/readyz`(capability-aware readiness) 를 노출하며, Cartesia 목소리는 API key와 비밀이 아닌 구성값이 모두 정확히 준비된 경우에만 함께 노출
3. PostgreSQL 헬스체크 통과 후 `poolbot` 컨테이너 시작
4. PoolBot이 데이터베이스 연결 및 마이그레이션을 수행
5. Discord 접속 전에 활성화된 자동 청소 정책을 읽어 등록. 조회에 실패하거나 같은 채널 ID가 서로 다른 길드에 등록되어 있으면 Discord에 접속하지 않고 시작을 중단. Discord `READY` 이후 복구용 조회가 실패하면 재시도
6. TTS 재생 시점에 PoolBot이 TTS sidecar 준비 상태를 확인한 뒤 준비가 확인되면 합성/송신을 시작

봇 실행 중에는 자동 청소 정책을 Discord 명령으로 변경하세요. 실행 중 `channels` 테이블을 직접 수정하거나 여러 봇 인스턴스로 같은 청소 정책을 변경하는 방식은 지원하지 않습니다.

### 3-B. 로컬에서 직접 실행

로컬 PostgreSQL 서버와 로컬 또는 Compose 기반 TTS sidecar가 필요합니다. 처음 직접 실행하기 전에 작업 디렉터리를 영속 파일시스템의 고정 경로에 준비하세요. 새로 복제하거나 만든 경로는 새 디렉터리와 각 상위 디렉터리 항목을 이미 영속화된 경로까지 동기화한 뒤 실행하세요. 신뢰하지 않는 사용자가 경로를 바꿀 수 없도록 보호하고, 재기동 시에도 같은 저널 경로를 사용하세요. 기존 `./logs`는 실행 사용자 소유의 실제 디렉터리여야 하며 그룹이나 다른 사용자에게 쓰기 권한을 주지 마세요. 시작 시 저널과 `logs` 및 이를 포함하는 작업 디렉터리를 동기화한 뒤에만 삭제 기록을 처리합니다:

```bash
# .env 준비
cp .env.example .env

# PostgreSQL 서버 시작 (macOS 예시)
brew services start postgresql@16

# 예전 브랜치 정리 전 마이그레이션 체인으로 만든 로컬 DB라면 먼저 reset
dropdb --if-exists poolbot

# 데이터베이스 생성
createdb poolbot

# 환경 변수 수정 (.env)
DATABASE_HOST=localhost
DATABASE_PORT=5432
DATABASE_USER=your_username
DATABASE_PASSWORD=your_password
DATABASE_NAME=poolbot
TTS_SYNTH_BASE_URL=http://localhost:8080

# 의존성 설치 및 빌드
# make deps는 godave/libdave의 네이티브 dave pkg-config 패키지도 ~/.local에 설치합니다.
# Linux x86_64/ARM64 기본 경로는 checksum-pinned prebuilt libdave이며,
# FORCE_BUILD=1을 지정하면 고정 libdave commit source build로 감사할 수 있습니다.
make deps
make tidy
make build

# 별도 로컬 프로세스 대신 Compose TTS sidecar를 사용할 경우
docker compose up -d poolbot_tts

# 봇 실행
./poolbot
```

### 4. 봇 상태 확인

```bash
# Docker 컨테이너 상태 확인
docker compose ps

# PoolBot 로그 확인
docker compose logs -f poolbot

# TTS sidecar 로그 확인
docker compose logs -f poolbot_tts

# PostgreSQL 연결 확인
docker exec poolbot_postgresql pg_isready -U poolbot
```

**Makefile 명령어:**
```bash
make deps         # libdave 네이티브 의존성 설치 + Go 모듈 다운로드
make native-deps  # libdave 네이티브 의존성만 설치/확인
make build        # Go 빌드
make test         # 전체 테스트
make race         # race detector 테스트
make tts-discord-e2e # 두 봇을 사용한 실제 Discord 음성 E2E probe 실행
make lint         # golangci-lint 실행
make docker-build # docker compose build 실행
make docker-build-source # PoolBot 이미지만 source-built libdave로 빌드
make docker-up    # docker compose up -d 실행
make docker-qa    # CI-equivalent Docker runtime QA 실행
make docker-live-qa # 수동 live synth smoke check 실행
make docker-down  # docker compose down 실행
make docker-logs  # 컨테이너 로그 확인
```

### 4-A. 저장소 기준 검증 명령

Task 8 기준의 저장소 검증은 아래 순서를 그대로 사용합니다.

```bash
make deps
make tidy
make build
make test
make race
TTS_E2E_VOICE_CHANNEL_ID=<voice-channel-id> TTS_E2E_TEXT_CHANNEL_ID=<text-channel-id> make tts-discord-e2e
make lint
docker compose config --quiet
docker compose build poolbot poolbot_tts
# Source-build audit path:
# docker compose build --build-arg LIBDAVE_FORCE_BUILD=1 poolbot
docker compose up -d poolbot_postgresql poolbot_tts

# Sidecar liveness check
docker compose exec -T poolbot_tts python - <<'PY'
import sys, time, urllib.request
deadline = time.time() + 240
url = 'http://localhost:8080/healthz'
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url) as resp:
            if resp.status == 200:
                sys.exit(0)
    except Exception:
        pass
    time.sleep(2)
sys.exit(1)
PY

docker compose exec -T poolbot_tts python - <<'PY'
import sys, time, urllib.request
deadline = time.time() + 240
url = 'http://localhost:8080/readyz?voice_key=gtts-ko'
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url) as resp:
            if resp.status == 200:
                sys.exit(0)
    except Exception:
        pass
    time.sleep(2)
sys.exit(1)
PY

# Sidecar runtime QA (GitHub CI runs the command below; the voice-specific /readyz poll above is an additional local verification step)
docker compose exec -T poolbot_tts python -m unittest discover -s /app -p 'test_*.py'

# Optional manual live synth smoke check (requires outbound network to the configured provider)
docker compose exec -T poolbot_tts python /app/test_app.py

# Opus encoder check (without attaching the persistent journal)
docker compose run --no-deps --rm --volume /app/logs poolbot ffmpeg -hide_banner -encoders | grep libopus
```

GitHub Actions CI(`.github/workflows/ci.yml`)는 pull request(열기·새 커밋·다시 열기), `develop`/`main` 브랜치로의 push, 수동 실행(`workflow_dispatch`)에서만 실행됩니다. 그 밖의 브랜치는 push 만으로는 CI가 실행되지 않으므로 PR을 열어야 검증됩니다. 같은 PR에 새 커밋이 올라오면 진행 중이던 이전 실행은 취소됩니다. CI는 Go 빌드/테스트/lint 와 Docker runtime QA 외에 `actionlint` 로 워크플로 파일을, `shellcheck` 로 `scripts/*.sh` 를 검사합니다.

실제 Discord 음성 E2E probe 는 `make tts-discord-e2e` 로 실행합니다. 이 probe 는 `DISCORD_TOKEN` 으로 실제 PoolBot 런타임을 새로 띄우고, `TTS_TEST_BOT_TOKEN` 으로 두 번째 봇을 접속시켜 같은 음성 채널에 참가시킨 뒤, 그 두 번째 봇이 `TTS_E2E_TEXT_CHANNEL_ID` 로 실제 트리거 메시지를 보내서 PoolBot의 일반 TTS ingress → admission → playback 경로를 통과시킵니다. 리스너 봇 기준의 `speaking` 시작 시점과 **sender SSRC로 식별된** 첫 non-DTX Opus 수신 시점 차이는 항상 JSON 으로 출력되며, 이 전이 기록은 로컬 evidence 로만 사용하고 Discord 원격 UI acknowledgement 를 deterministic 하다고 보지는 않습니다.

저장소에는 live 실행용 Go test 진입점도 포함되어 있습니다. `TTS_E2E_RUN_LIVE_TEST=true` 와 필요한 Discord/DB/TTS env 가 모두 설정된 상태에서 `go test ./internal/discorde2e -run TestRunLiveDiscordE2EProbe -v` 를 실행하면 실제 Discord E2E probe 를 테스트 형태로 돌릴 수 있습니다. env 가 없으면 이 테스트는 자동으로 skip 됩니다.

probe 는 PoolBot 이 쓰는 DB 를 빌려 쓰기만 하고 마이그레이션은 적용하지 않습니다. 적용되지 않은 마이그레이션이 있으면 실행을 거부하므로, 먼저 현재 빌드의 PoolBot 을 기동해 마이그레이션을 끝낸 뒤 probe 를 실행하세요.

TTS Opus 프레임은 Disgo 전송 계층에서 UDP로 동기 전송합니다. 마지막 오디오 프레임의 전송과 페이싱을 마치면 20 ms 간격으로 종료용 무음 Opus 프레임을 5개 전송하고, 재생 계층이 speaking 상태를 제어하는 경우 `Speaking(false)` 호출이 반환되면 별도 대기 없이 다음 재생으로 넘어갑니다. Disgo 직접 전송의 일반 음성은 첫 Opus 전송 시 speaking 을 켜지만, 명시적 사전 신호를 요청하는 전송 계층(Disgo 포함)에서 gTTS 는 `Speaking(true)` 를 호출하고 60 ms 뒤에 첫 오디오 프레임을 보냅니다. 이 순서는 송신 측 기준이며 Discord 원격 UI 갱신 시점을 보장하지 않습니다.

TTS latency 후속 수정과 검증 요약은 `docs/tts-latency-followup-verification.md` 에 문서화되어 있습니다.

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

### 데이터베이스와 삭제 저널 백업 및 복원

**TTS 타임스탬프 업그레이드(029):** `tts_channels`와 `tts_user_voices`의 `created_at`/`updated_at`에 기존 값이 하나라도 있으면, 마이그레이션 연결에 명시적인 UTC 검증 확인이 없을 때 봇 기동이 중단됩니다. 새 DB나 기존 값이 모두 `NULL`인 경우에는 확인 설정이 필요하지 않습니다.

1. 모든 기존 쓰기 작업을 중지하고 백업을 별도 DB에 복원해 검증하세요. 과거 쓰기 세션과 가져오기 경로의 기록을 확인해 네 열의 기존 값이 모두 UTC 벽시각인지 판단하세요. 현재 `TimeZone`은 증거가 아닙니다. 예를 들어 기존 DB 세션이 `Asia/Seoul`이었다면 `CURRENT_TIMESTAMP` 기본값과 트리거가 서울 벽시각을 저장할 수 있었습니다.
2. UTC가 아니거나 출처가 섞여 있다면, 별도 복원본에서 확인된 원래 시각으로부터 검증·승인된 정규화를 마친 경우에만 진행하세요. 원래 시각을 확인할 수 없으면 기동하지 마세요. 029는 과거 시간대를 추정하거나 값을 자동으로 정규화하지 않습니다.
3. 대상 DB에 모든 기존 값이 UTC 벽시각임을 확인한 뒤, 승인된 최초 기동에만 봇 프로세스의 환경 변수 `PGOPTIONS="-c poolbot.migration_029_provenance=verified-utc"`를 전달하세요. Compose에서는 임시 override로 `poolbot`의 환경에 이 값을 전달하고 `restart: "no"`로 자동 재시작을 막은 뒤, 운영자가 지켜보는 가운데 한 번만 기동하세요. 이 값은 운영자의 검증 확인이지 프로그램이 출처를 판별했다는 증거가 아닙니다. 확인값을 기본 `.env`, Compose 설정, DB 또는 역할의 상시 설정에 넣지 마세요. 실패하면 재시작하지 말고 원인을 조사하세요. 성공·실패 어느 경우에도 환경을 보존한 컨테이너를 그대로 재시작하지 말고, 정상 기동이 승인되면 임시 override 없이 컨테이너를 다시 생성하세요.

이 버전에서 아직 적용되지 않은 010·011·014·015는 각 트랜잭션 안에서만 UTC를 사용하므로 TTS 설정을 갱신할 때 새 `updated_at`을 UTC 벽시각으로 저장합니다. 마이그레이션은 각각 커밋되므로 029가 실패해도 먼저 적용된 마이그레이션은 되돌아가지 않습니다. 이전 버전에서 이미 적용된 마이그레이션은 다시 실행되지 않으며, 당시 기록된 값도 위의 출처 검증 대상입니다.

029 체크섬 불일치가 보고되면 기동을 중지하세요. 이미 적용된 다른 029가 있으면 UTC 확인값으로 우회하거나 `schema_migrations`를 수정하지 마세요. 적용 이력과 실제 데이터의 상태를 보존하고 백업에서 별도로 검증한 복구 절차를 사용하세요.

**백업:** 봇을 중지한 뒤 같은 시점의 DB와 삭제 저널을 함께 보존합니다. PostgreSQL 서비스는 덤프를 위해 실행 상태로 둡니다.
```bash
# 민감한 DB dump는 저장소 바깥의 보호된 경로에 저장하는 것을 권장
umask 077
export BACKUP_DIR="$HOME/poolbot-backups"
mkdir -p "$BACKUP_DIR"

docker compose stop poolbot
docker exec poolbot_postgresql pg_dump -U poolbot poolbot > "$BACKUP_DIR/poolbot-backup.sql"
tar -C ./logs -cpf "$BACKUP_DIR/poolbot-cleanup-topology.tar" .cleanup-topology
```

**복원:** 봇을 중지한 상태에서 DB 덤프와 같은 시점의 저널을 먼저 별도 경로에 풀어 확인하세요. 원본과 현재 상태를 보존하고, 검증된 DB와 저널만 함께 복원하세요. 백업 이후 관찰된 탈퇴·삭제를 별도로 정리할 수 없다면 봇을 다시 시작하지 마세요. 저널을 모르는 이전 바이너리로 롤백할 때도 미처리 기록이 남아 있으면 기동하지 마세요. 저널을 지원하는 버전으로 먼저 삭제 작업이 처리되었는지 확인하거나 봇을 중지한 상태로 유지하세요.

### 기존 `./data/postgres` 에서 named volume 으로 옮기기

현재 Compose 설정은 PostgreSQL 데이터를 호스트 경로가 아니라 Docker named volume(`postgres_data`)에 저장합니다. 따라서 기존 `./data/postgres` bind mount 데이터는 새 설정에서 자동으로 이어서 사용되지 않습니다.

기존 브랜치의 `poolbot_postgresql` 컨테이너가 아직 실행 중이든, 이미 내려가고 `./data/postgres` 디렉터리만 남아 있든, 아래 one-shot 자동화 경로를 우선 권장합니다.

```bash
# 기본값: DB restore/검증까지만 수행하고, 현재 스택 기동은 하지 않음
make migrate-legacy-db

# 삭제 저널이 도입되기 전의 DB에서만, 복원 검증 뒤 이어서 기동하려면 명시적으로 opt-in
START_AFTER_MIGRATE=1 make migrate-legacy-db
```

DB 마이그레이션 헬퍼는 삭제 저널을 옮기거나 검증하지 않습니다. 저널을 이미 사용 중인 데이터베이스는 위의 공동 백업·복원 절차를 적용하고 `START_AFTER_MIGRATE`를 사용하지 마세요.

이 명령은 다음 안전 규칙을 따릅니다.

- 먼저 실행 중인 legacy `poolbot_postgresql` 에서 논리 백업(`pg_dump -Fc`)을 생성합니다.
- legacy 컨테이너가 이미 내려갔다면, helper 가 Docker root-assisted copy 로 `./data/postgres` 를 timestamped snapshot 으로 복사한 뒤 그 snapshot 으로 임시 PostgreSQL 컨테이너를 띄워 논리 백업을 생성합니다. Docker rootless/bind-mount 권한 때문에 이 복사가 실패하면 running legacy 컨테이너 경로로 다시 시도하라는 안내와 함께 restore 전에 중단합니다.
- 실행 중인 legacy 컨테이너가 현재 checkout 의 `.env` 와 다른 `POSTGRES_USER` / `POSTGRES_DB` 를 사용 중이라면 helper 가 그 컨테이너 설정을 우선 사용합니다. 컨테이너가 이미 없고 snapshot 경로를 쓰는 경우에는 필요하면 `SOURCE_DATABASE_USER`, `SOURCE_DATABASE_PASSWORD`, `SOURCE_DATABASE_NAME` 으로 source 쪽 접속값을 명시하세요. DB password 는 host process argv 에 직접 싣지 않고 대상 컨테이너 내부의 임시 protected pgpass 파일로 전달한 뒤 명령 종료 시 삭제합니다.
- 백업 산출물은 기본적으로 저장소 밖 `$(HOME)/poolbot-backups` 아래에 timestamped 디렉터리로 보존됩니다. **Do not delete the backup** dump or `./data/postgres` bind mount data until you verify the current stack.
- 현재 named-volume 대상 DB 가 비어 있지 않고 legacy source 와 다르면 기본적으로 중단합니다. 정말 덮어써야 할 때만 `ALLOW_TARGET_OVERWRITE=1 make migrate-legacy-db` 로 명시적으로 허용하세요. 대상 DB 가 이미 named volume 위에서 실행 중이면 이 판단은 컨테이너를 내리기 전에 이뤄지고, 덮어쓰는 경우에는 기존 대상 DB 를 `poolbot-target-before-overwrite.dump` 로 먼저 백업한 뒤 초기화와 restore 를 하나의 트랜잭션으로 수행합니다. restore 트랜잭션을 시작하기 전에 실패하거나 중단(Ctrl-C, `SIGTERM`)되면 이번 실행이 내린 컨테이너를 다시 올립니다. 트랜잭션을 시작한 뒤에는 롤백이 확인된 경우(restore 스크립트 오류로 `psql` 이 종료 코드 3 을 반환)에만 다시 올리고, 그 밖의 실패나 중단에서는 대상 DB 가 교체되었을 수 있으므로 앱 컨테이너를 내려 둔 채 확인이 필요하다는 로그를 남깁니다. 실행 전 앱이 named-volume 대상 DB 를 사용하고 있지 않았다면(legacy 컨테이너가 source 인 경우 등) 컨테이너 교체 이후의 실패에서도 앱 컨테이너를 다시 올리지 않습니다. 그 밖의 신호(`SIGKILL`, `SIGHUP` 등)나 호스트 장애에서는 이 복구가 실행되지 않습니다.
- helper 가 source 백업을 보존한 뒤 컨테이너를 중단/삭제/재생성할 수 있는 지점에 진입하면 명시적인 lifecycle boundary 로그를 먼저 출력합니다. 데이터 보호의 기준은 named volume 과 백업 dump 이므로, 로그에 표시된 artifact 경로를 함께 보존하세요.
- restore 뒤에는 현재 런타임이 요구하는 local migration compatibility 검사(`schema_migrations`, `tts_user_voices`, migration 16 constraint shape`)를 같은 DB 에 대해 먼저 점검하고, 이 단계에서 실패하면 앱 스택을 올리기 전에 중단합니다. 이 정책의 소유자는 Go 런타임(`internal/database/database.go`)이며 helper 의 검사는 앱 기동 전 fail-fast mirror 입니다.
- 기본 완료 조건은 **restore + 데이터 검증 완료** 입니다. Discord/TTS 런타임까지 자동으로 올리는 것은 별도 부작용이 있을 수 있으므로 기본값에서는 하지 않습니다.
- `make migrate-legacy-db-verify` 와 CI 는 helper 의 Python 회귀/배선 테스트를 실행합니다. 실제 Docker data-directory snapshot → 임시 source container → named-volume restore 경로는 로컬 Docker 환경에서 `make migrate-legacy-db` 로 검증하세요.

다만 `./data/postgres` 가 실제 PostgreSQL data directory 여야 하며(`PG_VERSION` 필요), 임시 snapshot 컨테이너 기동을 위해 Docker 가 사용 가능해야 합니다. 이 조건을 충족하지 못하면 helper 는 restore 전에 중단하고 아래의 수동 절차를 사용하도록 안내합니다.

기존 로컬 데이터를 유지하려면 아래 순서를 수동으로도 수행할 수 있습니다.

```bash
# 1) 기존 bind-mount 기반 컨테이너가 살아 있다면 저장소 바깥의 보호된 경로에 논리 백업
umask 077
export BACKUP_DIR="$HOME/poolbot-backups"
mkdir -p "$BACKUP_DIR"
docker exec poolbot_postgresql pg_dump -U poolbot poolbot > "$BACKUP_DIR/poolbot-backup.sql"

# 2) 기존 컨테이너/볼륨 정리
docker compose down -v

# 3) 새 named volume 기반 Postgres 기동
docker compose up -d poolbot_postgresql

# 4) 새 볼륨에 복원
docker exec -i poolbot_postgresql psql -U poolbot -d poolbot < "$BACKUP_DIR/poolbot-backup.sql"

# 5) current stack 검증이 끝난 뒤에만 백업 정리 여부를 결정
```

기존 데이터를 버리고 새로 시작할 계획이라면 백업 단계 없이 `docker compose down -v && docker compose up -d` 만 수행해도 됩니다.

### 데이터베이스 초기화

브랜치 정리 전 마이그레이션 체인으로 이미 만들어진 로컬 데이터베이스는 현재 체인과 이력이 맞지 않을 수 있습니다. 그런 로컬 개발 DB는 업그레이드 대상으로 유지하지 말고, 아래처럼 recreate/reset 해서 새 체인으로 다시 시작하세요.

현재 런타임은 이런 오래된 로컬 개발 DB 상태를 더 이상 묵인하지 않습니다. 현재 migration chain과 맞지 않는 `schema_migrations` 이력이나 `tts_user_voices` 스키마가 남아 있으면 시작 시 명시적으로 실패하고 reset/recreate 를 요구합니다.

```bash
# 컨테이너와 볼륨 모두 삭제 (데이터 완전 삭제)
docker compose down -v

# 다시 시작 (새로운 데이터베이스)
docker compose up -d
```

## 사용 방법

1. 디스코드 서버에 봇을 초대합니다.
2. 봇을 사용할 관리자에게 역할을 설정합니다. (`풀봇`, `봇 관리자`, `봇관리자` 역할, 또는 서버 관리자 권한)
3. Discord Developer Portal에서 이 봇의 Gateway Intent 설정을 확인합니다. PoolBot의 TTS는 일반 텍스트 메시지 본문을 읽어야 하므로, 최소한 **Message Content Intent** 가 켜져 있어야 합니다. 이 설정이 꺼져 있으면 봇 시작 시 `websocket: close 4014: Disallowed intent(s)` 오류와 함께 Discord 세션 연결이 거부될 수 있습니다.
4. 디스코드 채널에서 다음 명령어를 사용하세요:

### 📝 메시지 삭제 명령어 (관리자 전용)

**명령어 형식:**
```
/풀봇 삭제 설정 채널:[채널 선택] 옵션:[비활성시 삭제/타이머 삭제/즉시 삭제] 시간:[시간]
/풀봇 삭제 상태 채널:[채널 선택]
/풀봇 삭제 끄기 채널:[채널 선택]
```

**옵션 설명:**
- `비활성시 삭제`: 마지막 활동 이후 기준 시간이 지나면 정리 (시간 필드 필수)
- `타이머 삭제`: 메시지 보관 시간을 기준으로 자동 삭제 (시간 필드 필수, 최소 1분)
- `즉시 삭제`: 지금으로부터 설정한 기간 동안의 메시지를 즉시 삭제 (시간 필드 선택사항, 없으면 전체 삭제)
- `/풀봇 삭제 상태 [채널]`: 지정한 채널의 설정 상태 확인 (채널 생략 시 현재 채널)

**운영 규칙:**
- 자동 삭제는 채널당 하나만 활성화됩니다. 비활성시 삭제와 타이머 삭제는 서로 배타적입니다.
- 저장된 자동 삭제 설정이 유효하지 않으면 정리 작업에서 건너뛰며, 다시 설정할 때까지 상태에 경고가 표시됩니다.
- Discord가 채널 접근 또는 삭제 권한을 세 차례 거부하면 해당 채널의 자동 삭제가 일시 중지됩니다. 설정은 유지되며 봇을 재시작하거나 권한을 복구하는 것만으로는 재개되지 않습니다.
- 봇 권한을 복구한 뒤 `/풀봇 삭제 상태`에서 저장된 모드와 시간을 확인하고, 권한이 있는 사용자가 같은 값으로 `/풀봇 삭제 설정`을 실행하면 재개됩니다. 봇은 대상 채널의 현재 권한을 다시 확인합니다.

**시간 형식:**
- `30초` 또는 `30s`
- `10분` 또는 `10m` 또는 `10` (단위 없으면 분으로 간주)
- `2시간` 또는 `2h`
- `1일` 또는 `1d`
- 자동 삭제 설정 제거는 `/풀봇 삭제 끄기 채널:[채널 선택]` 명령을 사용합니다.
- `전체` 또는 `all` (즉시 삭제에서 모든 메시지 삭제)

**자동 삭제 동작 설명:**
- 비활성시 삭제는 마지막 활동 이후 설정 시간만큼 지나면 정리됩니다.
- 타이머 삭제는 각 메시지의 저장된 만료 시각을 기준으로 정리됩니다. Discord 요청 지연이나 권한 문제로 실제 삭제는 늦어질 수 있습니다.
- Discord의 bulk delete 제한 때문에 매우 오래된 만료 메시지는 일괄 삭제 대상에서 제외되며, 느린 단건 삭제로 정리됩니다.

**사용 예시:**
```
/풀봇 삭제 설정 채널:#general 옵션:비활성시 삭제 시간:30분
/풀봇 삭제 설정 채널:#general 옵션:타이머 삭제 시간:10분
/풀봇 삭제 설정 채널:#general 옵션:즉시 삭제 시간:1일
/풀봇 삭제 설정 채널:#general 옵션:즉시 삭제 시간:전체
/풀봇 삭제 상태 채널:#general
/풀봇 삭제 끄기 채널:#general
```

### 🔊 TTS 명령어

**TTS 채널 설정 (서버 관리자 또는 관리자/풀봇/봇/봇 관리자/봇관리자 역할 전용):**
```
/풀봇 tts 채널 채널:[채널 선택]
```
PoolBot이 읽을 텍스트 채널을 저장합니다. 이 명령만으로는 PoolBot 재생 모드가 켜지지 않으며, PoolBot이 직접 재생하도록 하려면 아래의 `/풀봇 tts 봇` 명령으로 PoolBot 자신도 선택해야 합니다.

**TTS 봇 설정 (서버 관리자 또는 관리자/풀봇/봇/봇 관리자/봇관리자 역할 전용):**
```
/풀봇 tts 봇 봇:[봇 계정 선택]
```
PoolBot 자신을 선택하면 PoolBot이 음성 채널에 참여하여 TTS를 직접 재생합니다. 다른 봇을 선택하면 PoolBot은 음성 채널에 참여하지 않습니다.

**TTS 목소리 설정 (모든 사용자):**
```
/풀봇 tts 목소리 선택:[edge-female/edge-male/gtts-ko/(configured Cartesia voices)]
```
자신의 메시지가 읽힐 때 사용할 목소리를 저장합니다. 기본 선택지는 `edge-female`(Edge 여성), `edge-male`(Edge 남성), `gtts-ko`(gTTS 한국어)입니다. Cartesia는 `cartesia-haeun`, `cartesia-minji`, `cartesia-taehyun`, `cartesia-jaewon` 네 목소리가 모두 준비된 경우에만 함께 표시됩니다. 키가 없거나 sidecar의 비밀이 아닌 구성값이 정확히 준비되지 않으면 이 네 선택지는 모두 표시되지 않습니다.

Cartesia 한국어 공식 지원 목소리와 provider 요청 볼륨은 다음과 같습니다.

| 키 | 표시 이름 | 성별 | 요청 볼륨 |
|---|---|---|---:|
| `cartesia-haeun` | Haeun | 여성 | `0.78` |
| `cartesia-minji` | Minji | 여성 | `0.83` |
| `cartesia-taehyun` | Taehyun | 남성 | `1.17` |
| `cartesia-jaewon` | Jaewon | 남성 | `1.00` |

볼륨 값은 Edge 여성 음성과 체감 크기를 맞추기 위한 음성별 보정값이며 Cartesia 요청의 `generation_config.volume`에 직접 전달됩니다.

기본 목소리는 `TTS_DEFAULT_VOICE_KEY` 환경 변수로 제어하며, 저장소 기본값은 `edge-female` 입니다. 기본 경험을 Edge 음성으로 두고 싶다면 이 설정이 맞습니다. 반대로 Edge TTS 경로 대신 sidecar 기반 기본 경로를 사용하려면 `gtts-ko` 로 바꾸면 됩니다. `gtts-ko`도 합성 시 외부 Google TTS 서비스 접근이 필요합니다. 기존 설치에서 남아 있을 수 있는 레거시 값 `kr-default` 는 이제 같은 기본 경로인 `edge-female` 로 해석됩니다.
Cartesia 설정 또는 교체 뒤에는 `docker compose up -d --force-recreate poolbot_tts poolbot`로 sidecar와 PoolBot을 함께 재생성해야 Discord 명령 선택지가 갱신됩니다. 안전한 확인은 비밀값을 출력하지 않고 readiness만 조회하는 것입니다:
```bash
docker compose exec -T poolbot_tts python - <<'PY'
import sys, urllib.request
with urllib.request.urlopen('http://127.0.0.1:8080/readyz?voice_key=cartesia-haeun', timeout=5) as response:
    sys.exit(0 if response.status == 200 else 1)
PY
```
200이면 네 Cartesia 목소리가 함께 표시되고, 실패하면 네 목소리는 모두 숨겨집니다. API key 또는 보간된 Compose 환경을 출력하거나 로그에 남기지 마세요.

`/readyz?voice_key=edge-female`, `edge-male`, `gtts-ko` 요청은 Cartesia 외부 검사를 수행하지 않습니다. 키가 설정되어 있으면 응답의 `cartesia.status`는 `not_checked`(미검사)이며 장애를 뜻하지 않습니다. 키 미설정은 `not_configured`, 실제 Cartesia 카탈로그 검사 성공은 `ready`, 실패는 `unavailable`로 구분합니다. Cartesia 상태 확인에는 위의 Cartesia 전용 요청 또는 `/readyz`를 사용하세요. readiness 성공은 실제 음성 합성 성공을 보장하지 않습니다.

**사용 예시:**
```
/풀봇 tts 채널 채널:#voice-chat
/풀봇 tts 봇 봇:@PoolBot
/풀봇 tts 목소리 선택:edge-female
```

> **참고**: 이 문서에서 말하는 “재생 모드”는 TTS 봇 선택에 따른 동작 상태이고, “접근 제어 상태”는 채널/봇/채팅역할 구성이 완성됐는지를 뜻합니다. 둘은 별개입니다.

### 🔐 TTS 접근 게이팅 (선택된 TTS 봇 + 역할 기반 접근 제어)

새로운 TTS 접근 제어 관련 명령어:

```
/풀봇 tts 봇 봇:[봇 계정 선택]
/풀봇 tts 채팅역할 역할:[역할 선택]
```

설명 및 운영 규칙:

- `/풀봇 tts 봇`은 구성에서 선택된 TTS 봇 계정 ID를 저장합니다. PoolBot 자신을 선택하면 PoolBot이 TTS 봇으로 동작하며 음성 채널에 참여합니다. 다른 봇을 선택하면 PoolBot의 음성 참여가 비활성화되고, 선택한 봇이 TTS 봇이 됩니다. 선택한 계정은 서버 멤버여야 하고 실제 Discord 봇 계정이어야 합니다. 명령 성공 후에는 startup/config reconcile이 예약되어 실제 권한 동기화가 시도됩니다.
- `/풀봇 tts 채널`, `/풀봇 tts 봇`, `/풀봇 tts 채팅역할`은 서버 관리자 권한 또는 `관리자`, `풀봇`, `봇`, `봇 관리자`, `봇관리자` 역할을 가진 운영자만 사용할 수 있습니다.
- `/풀봇 tts 채팅역할`은 채팅 역할(chat role) ID를 저장하며, 이 명령은 봇이 해당 역할을 관리할 수 있는지 확인합니다. 즉, 봇은 서버에서 `Manage Roles` 권한을 가지고 있어야 하고, 봇의 최상위 역할이 설정된 채팅 역할보다 높은 위치에 있어야 합니다. 관리 불가능한 역할은 거부됩니다.
- 봇이 역할을 멤버에게 부여하려면 런타임에 봇 계정이 `Manage Roles` 권한을 가지고 있어야 합니다. 권한이 없거나 역할 계층이 적절하지 않으면 해당 채팅 역할 설정은 저장되지 않습니다.
- 부분 구성(예: 채널 ID만 설정되거나 역할 ID만 설정된 경우)은 데이터베이스에 그대로 저장됩니다. 그러나 채널 ID, 선택된 TTS 봇 사용자 ID, 채팅 역할 ID 세 가지가 모두 갖춰지기 전에는 역할 부여 및 해제 기능은 비활성 상태로 남습니다. 즉, 불완전한 구성은 보존되지만 동작하지 않습니다.
- 시작 시 복구(startup reconciliation): 봇은 시작 과정에서 모든 저장된 TTS 구성에 대해 조정 작업을 실행합니다. 선택된 TTS 봇이 PoolBot 자신이면 직접 재생 모드로 간주하고, 외부 봇이면 선택된 봇이 음성 참여의 기준이 됩니다. 봇이 아직 어떤 음성 채널에도 들어가 있지 않은 idle 상태라면, 현재 서버의 모든 음성 채널에 참가 중인 일반 사용자들에게 채팅 역할을 부여합니다. 선택된 TTS 봇이 특정 음성 채널에 들어가 있으면, 그 시점부터는 해당 봇과 같은 음성 채널에 있는 일반 사용자만 채팅 역할을 유지하거나 새로 받습니다. 봇이 음성 채널에서 나가면 다시 idle 상태로 돌아가며 전체 음성 참가자 기준으로 접근 권한이 확장됩니다. 일반 사용자가 음성 채널에서 나가거나 더 이상 대상 음성 채널에 속하지 않게 되면 해당 사용자의 추적된 채팅 역할은 회수됩니다. 다만 디스코드 멤버 정보가 sparse/incomplete 상태라면, 해당 사용자는 hydration이 따라잡을 때까지 **권한 부여 자체가 막히는 것이 아니라 fail-open grant 경로로 접근 권한을 먼저 보장하고**, ownership/cleanup 판단만 보수적으로 유지합니다. 이 재동기화는 구성 변경이나 음성 상태 변경 이벤트에서도 트리거됩니다.
- 실시간 Discord 멤버 역할 변경 반영 경계: 디스코드의 라이브 멤버-인텐트 기반 실시간 전체 멤버 재동기화는 제공하지 않습니다. 즉, 누군가 서버에서 수동으로 역할을 추가하거나 제거한 사항은 즉시 모든 내부 추적 상태에 반영되지 않습니다. 변경 내용은 음성 상태(voice-state) 이벤트, TTS 구성 변경, 또는 봇 시작 시의 재동기화에서만 반영됩니다.
- 트래킹된 부여(tracked grants) 안전 규칙: 봇이 자동으로 관리한 역할 부여만 봇의 추적 항목으로 등록됩니다. 수동으로 관리자나 다른 도구가 부여한 채팅 역할은 보호되며, 봇의 자동 정리 루틴에서 제거되지 않습니다. 또한 역할 제거는 트래킹 레코드에 의해 엄격하게 특정 `(guild_id, user_id, role_id)` 키로만 수행됩니다.

운영자 안내 예시:

1) 서버에 PoolBot을 초대할 때 봇에게 `Manage Roles` 권한을 부여하세요.
2) PoolBot이 관리하려는 채팅 역할은 봇의 역할보다 낮은 계층에 두세요.
3) `/풀봇 tts 채널`, `/풀봇 tts 봇`, `/풀봇 tts 채팅역할`을 차례로 설정하면 설정이 완전할 때 자동으로 음성 참가자에게 채팅 역할이 부여됩니다. 선택된 TTS 봇이 음성 채널에 없으면 모든 음성 채널 참가자가 대상이고, 선택된 TTS 봇이 특정 음성 채널에 들어가하면 그 채널 참가자만 대상으로 좁혀집니다. 선택된 TTS 봇이 다시 음성 채널에서 나가면 전체 음성 참가자 기준으로 다시 확장됩니다. 일반 사용자가 음성 채널에서 나가면 그 사용자의 채팅 역할은 회수됩니다. `/풀봇 tts 봇`에는 서버에 있는 봇 계정을 선택해야 합니다. 설정이 부분적이면 구성은 저장되지만 역할은 부여되지 않습니다. 즉, 접근 제어가 미완성이어도 선택된 봇 자체는 저장되며, 재생 모드 여부와는 별개입니다.

### 🔊 현재 TTS 재생 의미론

- `/풀봇 tts 봇`에서 **PoolBot 자신**을 선택하면 TTS 재생 모드가 활성화됩니다. 이 모드에서만 PoolBot이 음성 채널에 참가하고, 선택된 목소리에 따라 Edge, gTTS 또는 준비된 Cartesia 합성을 요청하며, `ffmpeg`로 Opus 인코딩 후 Discord에 재생합니다.
- Cartesia 목소리는 완료된 WAV 합성 결과만 재생하며 streaming, provider fallback, 다음 발화의 speculative lookahead를 사용하지 않습니다. 기존 Edge/gTTS 경로의 streaming, fallback, lookahead 동작은 유지됩니다.
- 입장 조건은 기존과 동일합니다. `/풀봇 tts 채널` 로 지정된 길드 텍스트 채널에, **현재 일반 음성 채널에 들어가 있는 사용자**가 메시지를 보내면 PoolBot이 그 사용자의 음성 채널에 참가해 읽습니다.
- PoolBot은 더 이상 각 메시지 뒤에 바로 퇴장하지 않습니다. 마지막으로 **실제로 TTS 재생을 완료한 시점**을 기준으로 `TTS_PLAYBACK_IDLE_TIMEOUT` 만큼 추가 재생이 없을 때만 음성 채널에서 나갑니다. 저장소 기본값은 `1h` 입니다.
- PoolBot이 참가 중인 음성 채널에서 **사람이 모두 나가고 봇만 남으면**, idle 타이머를 기다리지 않고 즉시 세션을 정리하고 음성 채널에서 퇴장합니다.
- `/풀봇 tts 봇`에서 **다른 봇 계정**을 선택하면 PoolBot의 TTS 재생과 음성 채널 참여는 비활성화됩니다. 접근 제어 설정은 유지되지만 PoolBot은 더 이상 TTS 오디오를 재생하지 않습니다. 이때 설정된 `/풀봇 tts 목소리`는 저장되지만, PoolBot이 아닌 외부 봇이 동작 중이므로 오디오에는 반영되지 않습니다.
- `edge-female` 과 `edge-male` 은 `edge-tts` 경로를 사용하며, 합성 시점에 외부 Microsoft Edge TTS 서비스로의 outbound network 접근이 필요합니다. `gtts-ko`와 준비된 Cartesia 목소리는 `poolbot_tts` sidecar로 합성합니다. Cartesia API key는 이 sidecar에만 전달됩니다.
- 현재 기본 Discord backend 와 self TTS 음성 연결은 `disgo`/`godave` 경로를 사용합니다. 이전 fork replace 및 외부 legacy SDK 의존성은 제거됐습니다.
- `/healthz` 는 프로세스 liveness 용이고, `/readyz` 는 엔진 capability 정보를 함께 반환합니다. 서비스 프로세스 기동만 확인할 때는 `/healthz` 를 사용하고, 특정 음성 엔진 준비를 엄격히 기다릴 때만 `/readyz?voice_key=<voice>` 를 사용하세요. 예를 들어 gTTS 준비 완료를 기다릴 때는 `/readyz?voice_key=gtts-ko` 를 사용합니다.
- `/readyz`는 구성된 목소리의 capability 정보를 반환합니다. Cartesia 목소리는 네 공개 키가 모두 준비될 때만 함께 나타납니다. Cartesia failure에는 Edge/gTTS fallback이 없습니다.
- TTS 메시지는 길드 텍스트 채널 중 `/풀봇 tts 채널`로 지정된 채널에서만 받아들입니다.
- 재생 대상은 **일반 음성 채널(Guild Voice)** 에 현재 접속 중인 작성자만 허용합니다. DM, thread/forum post, Stage 채널 작성자, 첨부파일만 있는 메시지는 읽지 않습니다.
- 재생 큐는 길드별 메모리 큐이며, 프로세스 재시작 후 이전 대기 음성은 다시 재생하지 않습니다.
- `TTS_PLAYBACK_IDLE_TIMEOUT` 은 "큐가 비어 있는 시간"이 아니라 **마지막 성공 재생 이후의 유휴 시간**을 뜻합니다. 따라서 중간에 새 TTS를 한 번 더 읽으면 퇴장 기준 시각도 그만큼 뒤로 밀립니다.
- 접근 제어 완성도(채널/봇/채팅역할 3요소 충족)와 재생 모드(PoolBot self 선택 여부)는 별개입니다. 즉, 채팅 역할 구성이 아직 덜 끝나도 PoolBot self 모드 자체는 Edge/gTTS 재생을 허용할 수 있습니다.
- 구조화된 정상 TTS telemetry(`tts_admission` accept, `tts_playback` `synth_success`/`playback_sender_completion`)와 일반 admission drop 로그는 현재 **`LOG_LEVEL=debug` 에서만** 보입니다. 기본값인 `LOG_LEVEL=info` 에서는 이 긴 timing 필드들이 숨겨지고, 실패/queue full/permission 문제 같은 경고 이상만 기본 로그에 남습니다.
- 사이드카의 정상 `synth_success`/`audio_probe` telemetry도 **`TTS_SERVER_LOG_LEVEL=debug` 에서만** 보입니다. Uvicorn HTTP access log는 기본 비활성화이며, 요청/헬스체크 access line이 필요하면 `TTS_SERVER_ACCESS_LOG=true` 로 켜세요.
- `LOG_LEVEL=debug` 상태에서 `event="tts_admission" outcome="drop" reason="selected_bot_external"` 가 보이면, 현재 길드 설정의 선택된 TTS 봇이 PoolBot 자신이 아니라는 뜻입니다. `/풀봇 tts 봇` 에서 PoolBot 자신을 다시 선택했는지, 그리고 저장된 선택값이 실제 실행 중인 PoolBot 계정과 일치하는지 먼저 확인하세요.
- `LOG_LEVEL=debug` 상태에서 `event="tts_admission" outcome="drop" reason="normalized_empty"` 가 일반 텍스트 메시지에서도 반복된다면, Discord가 메시지 본문을 비워서 전달하고 있을 가능성이 큽니다. 이 경우 Bot 코드가 `Message Content Intent` 를 요청하고 있어야 하며, Discord Developer Portal에서도 해당 intent가 활성화되어 있어야 합니다.

### 🎵 음악 명령어

**음악 채널 설정 (서버 관리자 또는 관리자/풀봇/봇/봇 관리자/봇관리자 역할 전용):**
```
/풀봇 음악 채널 채널:[채널 선택]
```

선택한 길드 텍스트 채널을 `music_channels`에 저장합니다. 등록된 음악 채널에서는 사용자가 보낸 YouTube 영상 URL 일반 메시지도 음악 추가 요청으로 소비합니다. 플레이리스트 전용 링크, 라이브 영상, 지역 제한 등 재생할 수 없는 링크는 대기열에 넣지 않고 같은 채널에 안전한 안내 메시지를 남깁니다.

**음악 재생/제어 (임베드 음악 패널):**

음악 채널을 설정하면 PoolBot은 해당 채널에 persistent 음악 패널을 생성하거나 갱신합니다. 사용자는 이 패널에서 추가 버튼으로 YouTube 검색어 또는 URL을 입력해 대기열에 넣고, 패널 버튼/표시 영역으로 정지, 이전/다음, 일시정지/재개, 대기열, 현재곡 상태를 확인·제어합니다. 이전의 음악 재생/정지/건너뛰기/대기열/현재곡 slash 하위 명령어는 더 이상 등록되지 않으며, 오래된 클라이언트나 stale interaction 이 해당 leaf 를 보내면 알 수 없는 음악 명령어로 처리됩니다.

음악 재생은 `MUSIC_DISCORD_TOKEN`으로 로그인한 별도 Discord 봇 계정과 별도 voice manager를 사용합니다. 이 값이 비어 있으면 패널에서 대기열에 추가되기 전에 설정 오류를 반환합니다. 따라서 PoolBot self TTS가 음성 채널에 있어도 음악 재생과 TTS 재생이 서로의 cross-feature voice lock으로 막히지 않습니다. 단, 음악 기능 내부에서는 같은 길드의 음악 세션이 하나의 음성 채널 소유권을 유지하므로 다른 음악 음성 채널로 동시에 재생을 시작할 수 없습니다. 긴 음악은 유한한 단일 YouTube 영상만 지원하며 라이브와 플레이리스트 묶음/확장은 지원하지 않습니다. 대기열의 곡은 임시 파일로 미리 저장하지 않고 현재 재생 중인 곡만 active download spool temp file을 만듭니다. `MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD`는 길드별 active spool 총 byte 수를 제한하며 기본값은 3221225472 bytes(3 GiB)입니다. `0`으로 설정하면 이 가드를 비활성화합니다. 재생 timeout은 알려진 트랙 길이에 `MUSIC_PLAYBACK_TIMEOUT_GRACE`를 더해 계산하며, 알 수 없는 길이는 stop/skip/shutdown으로 취소 가능한 cancel-only playback으로 처리됩니다. spool temp file은 정상 종료, 실패, 스킵, 정지, shutdown 등 재생 컨텍스트 종료 시 삭제됩니다.

음악 추가·검색 요청은 길드별 접수 순서(FIFO)를 유지합니다. 프로세스의 공유 음악 작업 관리자는 예약·대기 요청과 아직 끝나지 않은 실행 요청을 합쳐 최대 32개, 동시에 실행하는 요청은 최대 4개로 제한합니다. 실행 전에 취소된 요청은 이 접수 수에서 즉시 제외하지만, 실행 중인 요청은 실제로 종료될 때까지 포함합니다. 취소 안내는 기존 백그라운드 작업이 처리합니다. 안내 대기로 자원이 무한히 늘지 않도록 길드별 진행 요청과 대기 취소 안내를 합쳐 최대 10개, 처리 작업이 유지되는 길드는 전체 최대 32개로 제한합니다. 따라서 실행 요청 여유가 있어도 취소 안내나 길드 처리 작업의 별도 한도가 차면 새 접수가 거절될 수 있습니다. 접수 한도를 초과한 패널 요청은 메타데이터·검색 프로세스를 시작하지 않고 혼잡 안내로 거절합니다. 일반 YouTube URL 메시지의 음악 채널 설정 조회도 같은 한도 안에서 처리하며, 조회 결과 음악 채널이 아니면 기존 패널 갱신·TTS 경로로 넘깁니다. 한도 초과나 설정 확인 전 취소로 처리하지 못한 URL 메시지는 원문을 삭제하거나 음악 오류 안내를 보내지 않고 로그만 남깁니다. 이 경우 해당 메시지의 패널 갱신·TTS 처리도 생략합니다. 이 제한은 음악 추가·검색 및 URL 사전 확인 작업에 적용되며, 이미 재생 중인 곡의 수를 제한하는 설정은 아닙니다.

음악 채널 판정을 기다리는 URL 뒤의 일반 메시지는 길드별 원래 순서대로 TTS에 전달합니다. 판정 결과 음악 요청으로 소비되거나 취소된 URL은 해당 순서를 건너뛰고, 음악 채널이 아닌 URL은 뒤의 메시지보다 먼저 일반 처리로 넘깁니다. 이 순서 대기 버퍼는 재생 큐와 별개이며, 길드당 `TTS_QUEUE_CAPACITY_PER_GUILD`개(기본 32개, 판정 대기·처리 중 항목 포함), 전체 32개 길드까지 유지합니다. 한도가 차면 이미 접수한 메시지를 밀어내지 않고 새 메시지의 후속 처리를 생략하며 로그를 남깁니다. 원문 삭제나 오류 안내는 하지 않습니다. 음악 정지는 취소된 URL의 순서 대기를 해제하지만 이미 보관한 일반 메시지는 순서대로 처리합니다. 프로세스 종료 때는 아직 시작하지 않은 후속 처리를 취소합니다.

YouTube 메타데이터와 스트림 조회는 런타임의 `yt-dlp`를 사용합니다. Docker runtime image는 `yt-dlp`의 YouTube JavaScript challenge 해석을 위해 checksum-pinned Deno runtime도 함께 설치합니다. PoolBot은 yt-dlp 실행 시 `--remote-components ejs:github`를 명시해 Deno용 EJS challenge solver component 다운로드를 허용합니다. Deno와 EJS component는 bot-verification/cookie 요구를 우회하는 장치가 아니라, yt-dlp가 지원하는 JS runtime/component 부재 때문에 발생하는 signature/player 해석 실패를 줄이기 위한 런타임 의존성입니다. Docker Compose에서 `YTDLP_PROXY=socks5h://127.0.0.1:18081`를 쓰면 컨테이너 자기 자신을 보게 되므로, 컨테이너에서 접근 가능한 SOCKS endpoint를 사용해야 합니다. Compose 런타임은 `host.docker.internal` 별칭을 제공하므로, 프록시가 Docker 컨테이너에서 닿는 인터페이스에 바인딩되어 있다면 `YTDLP_PROXY=socks5h://host.docker.internal:18081`를 사용할 수 있습니다. loopback-only SSH 터널은 PoolBot을 호스트에서 직접 실행하거나 host-network canary로 검증하세요.


## 기술 스택

- **언어**: Go 1.26.11+ (`go.mod` 기준, `godave/libdave` 기반 DAVE 음성 경로 때문에 CGO 및 `pkg-config` 필요)
- **Discord 라이브러리**: 기본 gateway/backend 및 self TTS voice 경로는 `github.com/disgoorg/disgo` + `github.com/disgoorg/godave/golibdave` 사용
- **데이터베이스**: PostgreSQL 16 (pgx/v5 드라이버)
- **로깅**: logrus v1.10.2 + lumberjack (자동 로그 로테이션)
- **환경변수**: godotenv v1.5.1
- **컨테이너**: Docker + `docker compose` (Multi-stage build)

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
│  │ - TTS Runtime │    │   poolbot    │  │
│  └──────────────┘    └──────────────┘  │
│         ↓                   ↓          │
│      ./logs      Docker named volume   │
│                        (postgres_data) │
└────────────────────────────────────────┘
```

**데이터베이스 스키마:**
- `channels`: 채널별 자동 삭제 설정
- `tts_channels`: TTS 활성화 채널 목록
- `tts_user_voices`: 사용자별 TTS 목소리 설정
- `music_channels`: 길드별 음악 텍스트 채널 등록 설정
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
- `./logs/.cleanup-topology/`는 로그가 아니라 Discord 길드 탈퇴·채널 삭제의 미처리 기록입니다. 컨테이너를 교체하거나 로그를 정리할 때 지우지 마세요. 봇 한 인스턴스만 이 디렉터리를 사용해야 하며, 파일 및 디렉터리 동기화(`fsync`)가 지원되는 영속 파일시스템이 필요합니다.
- DB 백업·복원 또는 호스트 이전 시 봇을 중지하고 DB와 이 디렉터리를 함께 보존하세요. 디렉터리 유실이나 서로 다른 시점의 복원 후에는 이전 삭제 작업이 안전하다고 가정하지 말고 봇을 중지한 상태에서 확인하세요. 복구는 저널에 동기화된 기록에 한합니다. 핸들러에 전달되지 않았거나, 저장소 장애나 강제 종료로 동기화가 끝나지 않은 이벤트까지 복구하지는 못합니다. 종료는 이미 시작된 저널 쓰기와 알려진 재시도를 남은 종료 시간 동안 기다립니다. 저널 종료 오류가 발생하면 새 인스턴스의 안전한 기동을 가정하지 말고 저장소와 미처리 범위를 먼저 확인하세요.

### 시간 일관성
- UTC 기반 데이터 저장으로 타임존 문제 해결
- PostgreSQL TIMESTAMP 타입 사용
- 표시 시에만 설정된 timezone 변환

### 에러 처리 및 회복력
- Discord API 실패 시 자동 재시도 (1회)
- Bulk delete 실패 시 원인별 처리
  - 429/408/5xx/전송 오류: 개별 삭제로 폴백하지 않고 배치를 유지해 재시도 (즉시 삭제에서는 오류로 보고)
  - 채널 없음(10003)/접근 불가(50001): 개별 삭제 없이 배치 실패 처리
  - 그 밖의 실패: 개별 삭제 자동 폴백
- Bulk delete 대상이 아닌 오래된 메시지(약 14일 경과)는 처음부터 개별 삭제
- 데이터베이스 연결 실패 시 명확한 에러 메시지

### Docker 최적화
- Go 멀티스테이지 빌드로 이미지 크기 최소화
- Healthcheck 지원 (PostgreSQL 및 TTS sidecar, `start_period` 60초). PoolBot 컨테이너는 HTTP endpoint가 없어 healthcheck를 두지 않습니다.
- 비루트 사용자 실행 (PoolBot uid 1000, TTS sidecar uid 10001)
- PoolBot 컨테이너는 `init: true`로 yt-dlp/ffmpeg 자식 프로세스를 회수하고, `stop_grace_period: 20s`로 10초 shutdown watchdog보다 길게 종료를 기다립니다. 시작 중 종료 신호나 Discord 접속 시간 초과가 발생하면 진행 중인 접속을 취소한 뒤 런타임·DB·로그를 순서대로 닫습니다. 이 정리가 멈춰도 watchdog이 프로세스를 종료합니다.
- 런타임 base image와 uv image는 tag와 digest를 함께 고정
- 네트워크 격리 및 서비스 간 자동 연결

## 트러블슈팅

### PostgreSQL 연결 실패

**증상:** `failed to ping database` 에러

**해결 방법:**
```bash
# PostgreSQL 컨테이너 상태 확인
docker compose ps

# PostgreSQL 로그 확인
docker compose logs poolbot_postgresql

# PostgreSQL 헬스체크 확인
docker exec poolbot_postgresql pg_isready -U poolbot

# 컨테이너 재시작
docker compose restart poolbot_postgresql
docker compose restart poolbot
```

### 마이그레이션 실패

**증상:** `failed to execute migration` 에러

**해결 방법:**
```bash
# 마이그레이션 상태 확인
docker exec poolbot_postgresql psql -U poolbot -d poolbot -c "SELECT * FROM schema_migrations;"

# 실패한 마이그레이션과 오류 원인을 확인할 때까지 봇을 중지하고 DB를 보존하세요.
# 029의 UTC 검증 오류는 위의 TTS 타임스탬프 업그레이드 절차를 따르세요.
```

### 봇이 Discord에 연결되지 않음

**증상:** `Failed to create bot` 또는 연결 타임아웃

**해결 방법:**
```bash
# .env 파일의 DISCORD_TOKEN 확인
cat .env | grep DISCORD_TOKEN

# 봇 로그 확인
docker compose logs poolbot

# 네트워크 연결 확인
docker network inspect poolbot_poolbot_network
```

### 데이터베이스 권한 문제

**증상:** `permission denied` 에러

**해결 방법:**
```bash
# 현재 Compose는 PostgreSQL 데이터를 Docker named volume에 저장합니다.
# 따라서 예전 bind mount 경로(`./data/postgres`) 권한을 직접 고치는 방식은 더 이상 기본 해결책이 아닙니다.

# PostgreSQL 컨테이너/볼륨 상태 확인
docker compose ps
docker volume ls | grep postgres_data

# 컨테이너 재생성
docker compose down
docker compose up -d

# 로컬 개발 DB를 완전히 초기화해야 하면 named volume까지 제거 (데이터 삭제 주의)
docker compose down -v
docker compose up -d
```

과거 bind mount 방식에서 남은 `./data/postgres` 디렉터리는 새 설정에서 사용되지 않습니다. 필요하다면 위의 백업/복원 절차로 named volume 쪽으로 데이터를 옮긴 뒤 정리하세요.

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
│   │   ├── tts_ingress.go      # TTS admission / normalization
│   │   ├── tts_session_manager.go # 길드별 TTS 큐/세션 관리
│   │   ├── tts_playback.go     # Edge/gTTS synth + ffmpeg + Discord 재생
│   │   └── voice_adapter.go    # Discord voice seam
│   ├── config/
│   │   └── config.go           # 환경 변수 로딩
│   ├── database/
│   │   ├── database.go         # DB 연결 및 마이그레이션
│   │   ├── repository.go       # 쿼리 메서드
│   │   └── migrations/
│   │       ├── 001_initial_schema.sql
│   │       ├── ...
│   │       ├── 014_add_tts_channel_config_generation.sql
│   │       └── 015_migrate_tts_user_voice_to_voice_key.sql
│   ├── models/
│   │   ├── channel.go          # 채널 모델
│   │   └── tts.go             # TTS 모델
│   ├── logger/
│   │   └── logger.go          # 로깅 설정
│   └── errors/                 # 커스텀 에러 타입
├── logs/
│   └── poolbot.log           # 애플리케이션 로그
├── docker-compose.yml        # PoolBot + PostgreSQL + TTS sidecar 구성
├── services/
│   └── tts-server/          # Python TTS HTTP sidecar
├── Dockerfile               # 멀티스테이지 빌드
├── .env                     # 환경 변수 (gitignore)
├── go.mod                   # Go 모듈 정의
└── README.md               # 이 문서
```

## Gateway READY storm 대응

`event="gateway_ready_storm"` 로그가 보이면 10분 이내에 RESUMED 없이 3회 연속 READY가 발생한 것입니다. 봇은 `fatal bot error`를 반환하고 `Stop`으로 세션을 정리한 뒤 프로세스를 종료합니다. 종료가 10초 이상 걸리면 watchdog이 강제로 종료합니다. Docker Compose의 `restart: unless-stopped`가 프로세스를 재시작합니다.

재시작 후에도 같은 로그가 반복되면 `DISCORD_TOKEN`/`MUSIC_DISCORD_TOKEN`을 재발급하고, `error while parsing gateway message`의 `cause=` 값과 disgo 버전을 확인하세요. READY storm 가드와 identify rate limiter는 토큰 보호를 위한 방어선입니다. 근본 원인은 disgo 0.19.x가 gateway decode 오류를 reconnect로 처리한 동작이며, 0.20.0+는 알 수 없는 Discord 타입을 `Unknown*`로 디코딩하고 gateway decode 오류를 reconnect로 처리하지 않고 로그만 남깁니다.
