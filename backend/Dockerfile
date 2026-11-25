FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /usr/local/bin/uv

WORKDIR /srv
ENV UV_PROJECT_ENVIRONMENT=/srv/.venv \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    PATH="/srv/.venv/bin:$PATH"

# 의존성 레이어를 먼저 만들어 코드만 바뀌면 재설치하지 않게 한다
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

COPY app ./app

# collector / processor / api는 같은 이미지를 쓰고 compose의 command로 진입점을 고른다
CMD ["uvicorn", "app.api:app", "--host", "0.0.0.0", "--port", "8000"]
