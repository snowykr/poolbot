# PoolBot - 디스코드 채널 메시지 자동 정리 봇

PoolBot은 디스코드 채널에서 오래된 메시지를 자동으로 정리해주는 봇입니다. 특정 시간 간격으로 메시지를 자동 삭제하거나, 특정 기간 이전의 메시지를 일괄 삭제하는 기능을 제공합니다.

## 주요 기능

- **주기적 메시지 삭제**: 설정한 시간 간격으로 채널의 메시지를 자동으로 정리
- **즉시 메시지 삭제**: 특정 기간 이전의 메시지를 즉시 삭제
- **다양한 시간 단위 지원**: 분, 시간, 일 단위로 설정 가능
- **채널별 개별 설정**: 각 채널마다 다른 설정으로 운영 가능

## 설치 및 실행 방법

### 사전 요구사항

- Python 3.8 이상
- pip (Python 패키지 관리자)

### 1. 저장소 클론

```bash
git clone https://github.com/yourusername/poolbot.git
cd poolbot
```

### 2. 가상 환경 설정 및 활성화

```bash
python -m venv .venv
source .venv/bin/activate  # Windows의 경우: .venv\Scripts\activate
```

### 3. 의존성 설치

```bash
pip install -r requirements.txt
```

### 4. 환경 변수 설정

`.env` 파일을 생성하고 다음 내용을 추가하세요:

```
DISCORD_TOKEN=your_discord_bot_token_here
```

### 5. 봇 실행

```bash
python run.py
```

### Docker를 사용한 실행 (선택사항)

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
   - `끄기`

## 기술 스택

- Python 3.8+
- discord.py
- APScheduler
- python-dotenv
- rich (로깅용)
