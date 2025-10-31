FROM ghcr.io/astral-sh/uv:python3.10-bookworm-slim

# 작업 디렉토리 설정
WORKDIR /app

# uv 환경 변수 설정
ENV UV_SYSTEM_PYTHON=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

# 의존성 파일 복사
COPY pyproject.toml ./

# uv를 사용하여 의존성 설치 (lock 파일이 있으면 사용, 없으면 생성)
RUN uv sync --no-dev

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
