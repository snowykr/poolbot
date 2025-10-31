FROM ghcr.io/astral-sh/uv:python3.10-bookworm-slim

# 작업 디렉토리 설정
WORKDIR /app

# 의존성 파일 복사 (순서 주의: lock이 캐시 키가 됨)
COPY pyproject.toml uv.lock ./

# lock 기반 설치 (재현 가능 빌드)
RUN uv sync --frozen --no-dev

# 애플리케이션 코드 복사
COPY . .

# 파일 저장을 위한 디렉토리 생성 및 권한 설정
RUN mkdir -p /app/logs /app/json_files && \
    chmod -R 777 /app

# 사용자 전환 (root가 아닌 사용자로 실행)
RUN useradd -m appuser && chown -R appuser:appuser /app
USER appuser

# venv를 자동으로 활성화해 실행
CMD ["uv", "run", "python", "run.py"]
