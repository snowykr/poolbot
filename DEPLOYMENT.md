# 배포 가이드

## 빠른 시작

### 로컬 개발 환경

```bash
# 1. 환경 변수 설정
cp .env.example .env
# .env 파일을 열어 DISCORD_TOKEN 입력

# 2. 빌드 및 실행
make build
make run

# 또는 한 번에
make run
```

### Docker 배포 (권장)

```bash
# 1. 환경 변수 설정
cp .env.example .env
# .env 파일을 열어 DISCORD_TOKEN 입력

# 2. Docker 빌드 및 실행
make docker-build
make docker-up

# 3. 로그 확인
make docker-logs

# 4. 중지
make docker-down
```

## 프로덕션 배포

### 1. 서버 준비

```bash
# Go 설치 (필요한 경우)
wget https://go.dev/dl/go1.21.0.linux-amd64.tar.gz
sudo tar -C /usr/local -xzf go1.21.0.linux-amd64.tar.gz
export PATH=$PATH:/usr/local/go/bin

# 또는 Docker만 설치
sudo apt-get update
sudo apt-get install docker.io docker-compose
```

### 2. 프로젝트 클론

```bash
git clone https://github.com/snowykr/poolbot.git
cd poolbot
git checkout migration/golang  # 또는 main (마이그레이션 후)
```

### 3. 환경 설정

```bash
# 환경 변수 파일 생성
cp .env.example .env

# 환경 변수 편집
nano .env
```

필수 환경 변수:
```env
DISCORD_TOKEN=your_actual_discord_bot_token
DATABASE_PATH=./data/poolbot.db
LOG_LEVEL=info
TZ=Asia/Seoul
```

### 4. 데이터 마이그레이션 (Python에서 전환하는 경우)

```bash
# 기존 JSON 데이터가 있는 경우
mkdir -p data
make migrate
```

### 5. 배포 방법 선택

#### Option A: Docker 배포 (권장)

```bash
# 빌드
docker-compose build

# 백그라운드 실행
docker-compose up -d

# 상태 확인
docker-compose ps

# 로그 확인
docker-compose logs -f poolbot
```

#### Option B: systemd 서비스 (Linux)

```bash
# 빌드
make build

# systemd 서비스 파일 생성
sudo nano /etc/systemd/system/poolbot.service
```

서비스 파일 내용:
```ini
[Unit]
Description=PoolBot Discord Bot
After=network.target

[Service]
Type=simple
User=your_user
WorkingDirectory=/path/to/poolbot
ExecStart=/path/to/poolbot/poolbot
Restart=always
RestartSec=10
StandardOutput=append:/path/to/poolbot/logs/poolbot.log
StandardError=append:/path/to/poolbot/logs/poolbot_error.log

[Install]
WantedBy=multi-user.target
```

서비스 시작:
```bash
sudo systemctl daemon-reload
sudo systemctl enable poolbot
sudo systemctl start poolbot
sudo systemctl status poolbot
```

#### Option C: 직접 실행 (개발/테스트)

```bash
# 빌드 및 실행
make run

# 또는
./poolbot
```

## 모니터링

### 로그 확인

```bash
# Docker
docker-compose logs -f poolbot

# systemd
sudo journalctl -u poolbot -f

# 파일
tail -f logs/*.txt
```

### 상태 확인

```bash
# Docker
docker-compose ps

# systemd
sudo systemctl status poolbot

# 프로세스
ps aux | grep poolbot
```

### 데이터베이스 확인

```bash
# SQLite CLI 설치
sudo apt-get install sqlite3

# 데이터베이스 접속
sqlite3 data/poolbot.db

# 채널 설정 확인
SELECT * FROM channels;

# 종료
.quit
```

## 업데이트

### Docker 업데이트

```bash
# 최신 코드 가져오기
git pull origin main

# 재빌드 및 재시작
docker-compose down
docker-compose build
docker-compose up -d
```

### systemd 업데이트

```bash
# 최신 코드 가져오기
git pull origin main

# 재빌드
make build

# 서비스 재시작
sudo systemctl restart poolbot
```

## 백업

### 데이터베이스 백업

```bash
# 자동 백업 스크립트
#!/bin/bash
BACKUP_DIR="/path/to/backups"
DATE=$(date +%Y%m%d_%H%M%S)
cp data/poolbot.db "$BACKUP_DIR/poolbot_$DATE.db"

# 7일 이상 된 백업 삭제
find "$BACKUP_DIR" -name "poolbot_*.db" -mtime +7 -delete
```

### 로그 백업

```bash
# 로그 압축 및 백업
tar -czf logs_backup_$(date +%Y%m%d).tar.gz logs/
```

## 문제 해결

### 봇이 시작되지 않음

1. 환경 변수 확인
```bash
cat .env
```

2. 로그 확인
```bash
tail -f logs/*.txt
```

3. 데이터베이스 권한 확인
```bash
ls -la data/
chmod 644 data/poolbot.db
```

### 메모리 부족

```bash
# Docker 메모리 제한 설정 (docker-compose.yml)
services:
  poolbot:
    deploy:
      resources:
        limits:
          memory: 256M
```

### 디스크 공간 부족

```bash
# 오래된 로그 삭제
find logs/ -name "*.txt" -mtime +7 -delete

# Docker 정리
docker system prune -a
```

## 보안 권장사항

1. **환경 변수 보호**
```bash
chmod 600 .env
```

2. **데이터베이스 권한**
```bash
chmod 644 data/poolbot.db
```

3. **방화벽 설정** (필요한 경우)
```bash
# Discord API만 허용
sudo ufw allow out 443/tcp
```

4. **정기 업데이트**
```bash
# 주기적으로 업데이트 확인
git fetch origin
git log HEAD..origin/main --oneline
```

## 성능 최적화

### 1. 로그 레벨 조정

프로덕션 환경:
```env
LOG_LEVEL=info
```

디버깅:
```env
LOG_LEVEL=debug
```

### 2. 데이터베이스 최적화

```bash
# SQLite 최적화
sqlite3 data/poolbot.db "VACUUM;"
sqlite3 data/poolbot.db "ANALYZE;"
```

### 3. Docker 리소스 제한

```yaml
# docker-compose.yml
services:
  poolbot:
    deploy:
      resources:
        limits:
          cpus: '0.5'
          memory: 256M
        reservations:
          memory: 128M
```

## 지원

문제가 발생하면:
1. 로그 파일 확인
2. GitHub Issues에 보고
3. 환경 정보 포함 (OS, Go 버전, Docker 버전)
