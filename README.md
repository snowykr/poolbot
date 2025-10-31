# PoolBot - 디스코드 채널 메시지 자동 정리 봇

PoolBot은 디스코드 채널에서 오래된 메시지를 자동으로 정리해주는 봇입니다. 특정 시간 간격으로 메시지를 자동 삭제하거나, 특정 기간 이전의 메시지를 일괄 삭제하는 기능을 제공합니다.

## 주요 기능

- **주기적 메시지 삭제**: 설정한 시간 간격으로 채널의 메시지를 자동으로 정리
- **즉시 메시지 삭제**: 특정 기간 이전의 메시지를 즉시 삭제
- **다양한 시간 단위 지원**: 분, 시간, 일 단위로 설정 가능
- **채널별 개별 설정**: 각 채널마다 다른 설정으로 운영 가능
- **SQLite 데이터베이스**: 안정적이고 빠른 데이터 저장
- **고성능**: Golang으로 작성되어 빠르고 효율적

## 설치 및 실행 방법

### 사전 요구사항

- Go 1.21 이상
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
go mod download
go build -o poolbot ./cmd/poolbot
```

### 4. 봇 실행

```bash
./poolbot
```

### Docker를 사용한 실행 (권장)

```bash
docker-compose up -d
```

## 사용 방법

1. 디스코드 서버에 봇을 초대합니다.
2. 봇을 사용할 관리자에게 역할을 설정합니다. (`풀봇` 역할 권장, 서버 관리자 권한이 있는 유저는 역할 설정이 필요 없습니다.)
3. 봇이 사용할 명령어를 입력할 채널에서 다음 명령어를 사용하세요:

   - `/풀봇 채널: [채널 선택] 옵션: [설정/즉시삭제/상태] (시간: [시간])`

   **옵션 설명:**
   - `설정`: 주기적 메시지 삭제를 활성화
   - `즉시삭제`: 특정 기간 이전의 메시지를 즉시 삭제
   - `상태`: 현재 채널의 설정 상태 확인

   **시간 형식 예시(끄기 옵션 포함, 주기적 삭제 외에는 필드 입력 불필요):**
   - `10분`
   - `2시간`
   - `1일`
   - `10` (단위 미입력 시 기본 단위 '분' 적용)
   - `끄기`

### Python에서 마이그레이션하는 경우

기존 `channels.json` 데이터를 SQLite로 마이그레이션하려면:

```bash
# 데이터 디렉토리 생성
mkdir -p data

# JSON을 SQLite로 마이그레이션
go run tools/migrate_json_to_sqlite.go json_files/channels.json data/poolbot.db
```

## 기술 스택

- **언어**: Go 1.21+
- **Discord 라이브러리**: discordgo v0.29.0
- **데이터베이스**: SQLite3
- **로깅**: logrus v1.9.3
- **환경변수**: godotenv v1.5.1
- **컨테이너**: Docker & Docker Compose
