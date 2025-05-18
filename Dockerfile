FROM python:3.9-slim

# 작업 디렉토리 설정
WORKDIR /app

# pip 캐시 디렉토리 설정 및 업그레이드
ENV PIP_CACHE_DIR=/tmp/pip-cache
RUN mkdir -p ${PIP_CACHE_DIR} && chmod 777 ${PIP_CACHE_DIR}

# 필요한 시스템 패키지가 있는 경우 아래 주석을 해제하고 사용:
# RUN apt-get update && apt-get install -y --no-install-recommends <package-name> \
#     && rm -rf /var/lib/apt/lists/*

# 의존성 설치
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 애플리케이션 코드 복사
COPY . .

# 파일 저장을 위한 디렉토리 생성 및 권한 설정
RUN mkdir -p /app/logs /app/json_files && \
    chmod -R 777 /app

# 사용자 전환 (root가 아닌 사용자로 실행)
RUN useradd -m appuser && chown -R appuser:appuser /app
USER appuser

# 실행 명령
CMD ["python", "run.py"]
