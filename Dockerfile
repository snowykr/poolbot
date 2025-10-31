FROM python:3.10-slim

WORKDIR /app

# 의존성 파일 복사
COPY pyproject.toml uv.lock ./

# uv 설치 및 의존성 설치
RUN pip install --no-cache-dir uv && \
    uv sync --frozen --no-dev

# 소스 코드 복사
COPY . .

# 디렉토리 생성 및 사용자 설정
RUN mkdir -p logs json_files && \
    useradd -m -u 1000 appuser && \
    chown -R appuser:appuser /app

# appuser로 전환
USER appuser

# 실행
CMD [".venv/bin/python", "run.py"]
