"""API 키 인증과 분당 호출 제한 (HANDOFF §7.3).

- 키 원문은 저장하지 않고 SHA-512 해시만 저장한다. 키 자체가 충분히 긴 무작위 값이라
  비밀번호처럼 느린 해시(bcrypt 등)가 필요하지 않고, 요청마다 계산해도 부담이 없다.
- 조회 결과는 Redis에 60초 캐시한다. 요청마다 MySQL을 조회하지 않기 위해서다.
  대가: 키를 비활성화해도 최대 60초 동안은 통한다.
- 호출 제한은 분 단위 고정 윈도우(INCR + EXPIRE). 경계에서 최대 2배까지 몰릴 수 있는 한계가 있다.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from dataclasses import asdict, dataclass

import aiomysql
import redis.asyncio as redis
from fastapi import HTTPException, Request, Response, Security
from fastapi.security import APIKeyHeader

from app.config import settings

log = logging.getLogger("api.auth")

CACHE_TTL_S = 60

api_key_header = APIKeyHeader(
    name="X-API-Key",
    auto_error=False,
    description="발급받은 API 키. `scripts/create_api_key.py`로 발급한다.",
)


@dataclass(frozen=True)
class Client:
    id: int
    name: str
    rate_limit_per_min: int


def hash_key(raw: str) -> str:
    return hashlib.sha512(raw.encode("utf-8")).hexdigest()


async def lookup_client(r: redis.Redis, pool: aiomysql.Pool, raw_key: str | None) -> Client | None:
    if not raw_key:
        return None
    h = hash_key(raw_key)
    cache_key = f"apikey:{h}"

    try:
        cached = await r.get(cache_key)
    except redis.RedisError:
        cached = None  # 캐시 장애면 DB로 간다
    if cached is not None:
        data = json.loads(cached)
        return None if data.get("invalid") else Client(**data)

    async def query() -> tuple | None:
        async with pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(
                "SELECT id, name, rate_limit_per_min FROM api_client"
                " WHERE api_key_hash = %s AND active = 1",
                (h,),
            )
            return await cur.fetchone()

    try:
        row = await asyncio.wait_for(query(), settings.mysql_timeout_s)
    except Exception as e:
        log.error("api_key_lookup_failed", extra={"fields": {"error": f"{type(e).__name__}: {e}"}})
        raise HTTPException(503, "인증 저장소에 연결할 수 없습니다") from e

    client = Client(id=row[0], name=row[1], rate_limit_per_min=row[2]) if row else None
    # 틀린 키도 짧게 캐시한다. 같은 틀린 키로 반복 호출할 때 DB를 때리지 않게 한다.
    payload = json.dumps(asdict(client) if client else {"invalid": True})
    try:
        await r.set(cache_key, payload, ex=CACHE_TTL_S)
    except redis.RedisError:
        pass
    return client


def rate_window(now: float) -> tuple[int, int]:
    """(분 번호, 다음 분까지 남은 초). Retry-After는 최소 1초."""
    minute = int(now // 60)
    retry_after = max(1, 60 - int(now % 60))
    return minute, retry_after


async def check_rate_limit(r: redis.Redis, client: Client, now: float | None = None) -> tuple[bool, int, int]:
    """(허용 여부, 남은 횟수, Retry-After 초)."""
    minute, retry_after = rate_window(time.time() if now is None else now)
    key = f"ratelimit:{client.id}:{minute}"
    # INCR과 EXPIRE를 한 번에 보낸다. 따로 보내면 INCR 직후 죽었을 때 만료 없는 키가 남는다.
    pipe = r.pipeline(transaction=True)
    pipe.incr(key)
    pipe.expire(key, 60, nx=True)
    count, _ = await pipe.execute()
    remaining = max(0, client.rate_limit_per_min - count)
    return count <= client.rate_limit_per_min, remaining, retry_after


async def require_client(
    request: Request,
    response: Response,
    api_key: str | None = Security(api_key_header),
) -> Client:
    """REST 엔드포인트용 의존성: 인증(401) → 호출 제한(429)."""
    app = request.app
    client = await lookup_client(app.state.redis, app.state.db, api_key)
    if client is None:
        raise HTTPException(
            401,
            "API 키가 없거나 올바르지 않습니다",
            headers={"WWW-Authenticate": "ApiKey"},
        )

    try:
        allowed, remaining, retry_after = await check_rate_limit(app.state.redis, client)
    except redis.RedisError:
        # 제한 카운터 장애 때는 차단하지 않는다(fail-open). 시세 조회를 막는 쪽이 더 큰 장애다.
        log.warning("rate_limit_unavailable", extra={"fields": {"client_id": client.id}})
        return client

    headers = {
        "X-RateLimit-Limit": str(client.rate_limit_per_min),
        "X-RateLimit-Remaining": str(remaining),
    }
    if not allowed:
        raise HTTPException(
            429,
            "분당 호출 한도를 넘었습니다",
            headers={**headers, "Retry-After": str(retry_after)},
        )
    response.headers.update(headers)
    return client
