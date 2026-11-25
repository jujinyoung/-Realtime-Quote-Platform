"""배포 API. 작업 0에서는 /health만 있다. REST·WS는 작업 3에서 추가한다."""

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.config import settings
from app.db import create_pool
from app.redis_client import create_redis


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = create_redis(settings)
    app.state.db = await create_pool(settings)
    try:
        yield
    finally:
        app.state.db.close()
        await app.state.db.wait_closed()
        await app.state.redis.aclose()


app = FastAPI(
    title="Realtime Quote Platform API",
    version="0.1.0",
    lifespan=lifespan,
)


async def _check_redis() -> bool:
    try:
        return bool(
            await asyncio.wait_for(app.state.redis.ping(), settings.redis_timeout_s)
        )
    except Exception:
        return False


async def _check_mysql() -> bool:
    async def ping() -> bool:
        async with app.state.db.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute("SELECT 1")
                return (await cur.fetchone()) == (1,)

    try:
        return await asyncio.wait_for(ping(), settings.mysql_timeout_s)
    except Exception:
        return False


@app.get("/health", tags=["ops"], summary="상태 요약 (인증 없음)")
async def health() -> JSONResponse:
    redis_ok, mysql_ok = await asyncio.gather(_check_redis(), _check_mysql())
    status = "OK" if redis_ok and mysql_ok else "DOWN"
    body = {
        "status": status,
        "components": {
            "redis": "ok" if redis_ok else "error",
            "mysql": "ok" if mysql_ok else "error",
        },
    }
    # DOWN이면 503을 줘서 로드밸런서·헬스체크가 바로 알아보게 한다
    return JSONResponse(body, status_code=200 if status != "DOWN" else 503)
