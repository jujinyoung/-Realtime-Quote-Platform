"""배포 API (HANDOFF §7.3).

REST  GET /v1/quotes/latest   최신가
      GET /v1/candles/1m      1분봉
WS        /v1/stream          실시간 시세·분봉 (연결 후 첫 메시지로 인증)
      GET /health             상태 요약 (인증 없음)
      GET /docs               OpenAPI 문서

가격·수량·sequential_id는 모두 문자열이다. 정밀도를 보존하고, sid는 2^53을 넘어서
JavaScript 숫자로 받으면 끝자리가 깨진다.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Annotated

import redis.asyncio as redis
from fastapi import Depends, FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.auth import Client, lookup_client, require_client
from app.config import settings
from app.db import create_pool
from app.health import HealthInput, evaluate, tick_ages
from app.logging_setup import setup_logging
from app.processor import GROUP, LATEST_KEY, dt_to_ms
from app.redis_client import create_redis
from app.stream_hub import Hub, Subscriber

log = logging.getLogger("api")

WS_AUTH_TIMEOUT_S = 5
WS_SEND_TIMEOUT_S = 10
WS_MAX_CONNECTIONS_PER_KEY = 3

# WebSocket 종료 코드 (4000번대는 애플리케이션 정의)
WS_BAD_REQUEST = 4400
WS_UNAUTHORIZED = 4401
WS_SLOW_CONSUMER = 4408
WS_TOO_MANY = 4429


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging(settings.log_level)
    app.state.redis = create_redis(settings)
    app.state.db = await create_pool(settings)
    # pub/sub 구독은 메시지를 기다리며 블록하므로 소켓 타임아웃이 긴 별도 연결을 쓴다
    app.state.hub_redis = create_redis(settings, socket_timeout=60)
    app.state.hub = Hub(app.state.hub_redis)
    hub_task = asyncio.create_task(app.state.hub.run(), name="hub")
    try:
        yield
    finally:
        hub_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await hub_task
        app.state.db.close()
        await app.state.db.wait_closed()
        await app.state.redis.aclose()
        await app.state.hub_redis.aclose()


app = FastAPI(
    title="Realtime Quote Platform API",
    version="0.2.0",
    description=(
        "업비트 공개 체결 데이터를 수집·가공해 최신가와 1분봉을 배포하는 데모 API.\n\n"
        "- 인증: `X-API-Key` 헤더 (없거나 틀리면 401)\n"
        "- 호출 제한: 키별 분당 고정 윈도우 (넘으면 429 + `Retry-After`)\n"
        "- 가격·수량은 정밀도 보존을 위해 문자열로 준다\n"
        "- WebSocket `/v1/stream`: 연결 후 첫 메시지로 "
        '`{"api_key": "...", "codes": ["KRW-BTC"]}`를 보낸다\n\n'
        "데이터 출처: 업비트 공개 API. 데모 목적으로만 사용하며 재배포하지 않는다."
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        o for o in os.getenv("WEB_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000").split(",") if o
    ],
    allow_methods=["GET"],
    allow_headers=["X-API-Key"],
    expose_headers=["X-RateLimit-Limit", "X-RateLimit-Remaining", "Retry-After"],
)


@app.middleware("http")
async def request_timeout(request: Request, call_next):
    """요청 전체 타임아웃 3초. 안쪽 호출(Redis 0.5초, MySQL 2초)보다 길어야 한다."""
    try:
        return await asyncio.wait_for(call_next(request), settings.request_timeout_s)
    except TimeoutError:
        log.warning("request_timeout", extra={"fields": {"path": request.url.path}})
        return JSONResponse({"detail": "요청 처리 시간이 초과됐습니다"}, status_code=504)


# ---------------------------------------------------------------------------
# 모델
# ---------------------------------------------------------------------------

class Quote(BaseModel):
    code: str = Field(examples=["KRW-BTC"])
    price: str = Field(description="체결가 (문자열 십진수)", examples=["79931000.00000000"])
    volume: str = Field(description="체결량", examples=["0.00125045"])
    ts: int = Field(description="체결 시각 (UTC epoch ms)")
    sid: str = Field(description="업비트 sequential_id (2^53을 넘어 문자열)")
    ask_bid: str | None = Field(None, description="ASK(매도) / BID(매수)")


class QuotesResponse(BaseModel):
    data: list[Quote]
    missing: list[str] = Field(description="아직 체결이 없어 최신가가 없는 종목")


class Candle(BaseModel):
    t: int = Field(description="분 시작 시각 (UTC epoch 초). 차트 라이브러리용")
    time: str = Field(description="분 시작 시각 (UTC ISO 8601)", examples=["2026-11-25T12:31:00Z"])
    open: str
    high: str
    low: str
    close: str
    volume: str
    trade_count: int


class CandlesResponse(BaseModel):
    code: str
    data: list[Candle]


ERRORS = {
    401: {"description": "API 키가 없거나 올바르지 않음"},
    429: {"description": "분당 호출 한도 초과. `Retry-After` 헤더를 본다"},
}


def parse_codes(raw: str) -> list[str]:
    codes = [c.strip().upper() for c in raw.split(",") if c.strip()]
    unknown = [c for c in codes if c not in settings.codes]
    if not codes or unknown:
        raise HTTPException(400, f"지원하지 않는 종목: {unknown or raw}. 지원 종목: {list(settings.codes)}")
    return list(dict.fromkeys(codes))


def to_utc_naive(dt: datetime) -> datetime:
    return dt.astimezone(UTC).replace(tzinfo=None) if dt.tzinfo else dt


# ---------------------------------------------------------------------------
# REST
# ---------------------------------------------------------------------------

@app.get("/v1/quotes/latest", response_model=QuotesResponse, responses=ERRORS, tags=["quotes"],
         summary="최신가")
async def latest_quotes(
    request: Request,
    client: Annotated[Client, Depends(require_client)],
    codes: Annotated[str, Query(description="쉼표로 구분한 종목 코드", examples=["KRW-BTC,KRW-ETH"])],
) -> QuotesResponse:
    wanted = parse_codes(codes)
    values = await request.app.state.redis.hmget(LATEST_KEY, wanted)
    data, missing = [], []
    for code, raw in zip(wanted, values):
        if raw is None:
            missing.append(code)
        else:
            data.append(Quote(**json.loads(raw)))
    return QuotesResponse(data=data, missing=missing)


@app.get("/v1/candles/1m", response_model=CandlesResponse, responses=ERRORS, tags=["candles"],
         summary="1분봉")
async def candles_1m(
    request: Request,
    client: Annotated[Client, Depends(require_client)],
    code: Annotated[str, Query(examples=["KRW-BTC"])],
    from_: Annotated[datetime | None, Query(alias="from", description="시작(포함). 시간대가 없으면 UTC")] = None,
    to: Annotated[datetime | None, Query(description="끝(제외). 시간대가 없으면 UTC")] = None,
    limit: Annotated[int, Query(ge=1, le=500, description="최대 500")] = 200,
) -> CandlesResponse:
    code = parse_codes(code)[0]
    start = to_utc_naive(from_) if from_ else datetime(1970, 1, 1)
    end = to_utc_naive(to) if to else datetime.now(UTC).replace(tzinfo=None) + timedelta(minutes=1)

    async def query():
        async with request.app.state.db.acquire() as conn, conn.cursor() as cur:
            # 범위 안에서 최근 limit개를 가져와 오래된 순으로 돌려준다
            await cur.execute(
                "SELECT bucket_start, open, high, low, close, volume, trade_count FROM candle_1m"
                " WHERE code = %s AND bucket_start >= %s AND bucket_start < %s"
                " ORDER BY bucket_start DESC LIMIT %s",
                (code, start, end, limit),
            )
            return await cur.fetchall()

    try:
        rows = await asyncio.wait_for(query(), settings.mysql_timeout_s)
    except TimeoutError as e:
        raise HTTPException(503, "분봉 저장소 응답이 늦습니다") from e

    data = [
        Candle(
            t=dt_to_ms(b) // 1000,
            time=b.strftime("%Y-%m-%dT%H:%M:%SZ"),
            open=str(o), high=str(h), low=str(lo), close=str(c), volume=str(v), trade_count=n,
        )
        for b, o, h, lo, c, v, n in reversed(rows)
    ]
    return CandlesResponse(code=code, data=data)


# ---------------------------------------------------------------------------
# WebSocket
# ---------------------------------------------------------------------------

@app.websocket("/v1/stream")
async def stream(ws: WebSocket) -> None:
    """연결 후 5초 안에 `{"api_key": "...", "codes": [...]}`를 보내야 한다.

    키를 쿼리스트링에 넣지 않는 이유: URL은 접근 로그·프록시 로그에 남는다.
    """
    await ws.accept()
    hub: Hub = ws.app.state.hub

    try:
        first = await asyncio.wait_for(ws.receive_json(), WS_AUTH_TIMEOUT_S)
    except (TimeoutError, ValueError, WebSocketDisconnect):
        await _close(ws, WS_UNAUTHORIZED, "auth message required within 5s")
        return
    if not isinstance(first, dict):
        await _close(ws, WS_BAD_REQUEST, "first message must be a JSON object")
        return

    try:
        client = await lookup_client(ws.app.state.redis, ws.app.state.db, first.get("api_key"))
    except HTTPException:
        await _close(ws, 1011, "auth backend unavailable")
        return
    if client is None:
        await _close(ws, WS_UNAUTHORIZED, "invalid api key")
        return

    codes = first.get("codes") or []
    if not isinstance(codes, list) or not codes or any(c not in settings.codes for c in codes):
        await _close(ws, WS_BAD_REQUEST, f"codes must be a subset of {list(settings.codes)}")
        return
    if hub.connections.get(client.id, 0) >= WS_MAX_CONNECTIONS_PER_KEY:
        await _close(ws, WS_TOO_MANY, f"max {WS_MAX_CONNECTIONS_PER_KEY} connections per key")
        return

    sub = Subscriber(set(codes))
    hub.register(client.id, sub)
    log.info("ws_subscribed", extra={"fields": {"client_id": client.id, "codes": codes}})
    try:
        await ws.send_json({"type": "subscribed", "codes": codes})
        # 첫 화면을 바로 그릴 수 있게 현재 최신가를 먼저 넣어 둔다
        try:
            for code, raw in zip(codes, await ws.app.state.redis.hmget(LATEST_KEY, codes)):
                if raw:
                    hub_payload = json.dumps({"type": "quote", **json.loads(raw)})
                    sub.offer("quote", code, hub_payload)
        except redis.RedisError:
            pass

        sender = asyncio.create_task(_send_loop(ws, sub, hub))
        receiver = asyncio.create_task(_receive_loop(ws))
        done, pending = await asyncio.wait({sender, receiver}, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            t.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
    finally:
        hub.unregister(client.id, sub)
        log.info("ws_closed", extra={"fields": {
            "client_id": client.id, "sent": sub.sent, "conflated": sub.conflated,
        }})


async def _send_loop(ws: WebSocket, sub: Subscriber, hub: Hub) -> None:
    while True:
        for message in await sub.next_batch():
            try:
                await asyncio.wait_for(ws.send_text(message), WS_SEND_TIMEOUT_S)
            except TimeoutError:
                # 10초 동안 한 건도 못 보냈다면 받는 쪽이 멈춘 것이다. 끊어서 자원을 돌려받는다.
                hub.dropped_clients += 1
                log.warning("ws_slow_consumer_dropped")
                await _close(ws, WS_SLOW_CONSUMER, "slow consumer")
                return
            except (WebSocketDisconnect, RuntimeError):
                return
            sub.sent += 1


async def _receive_loop(ws: WebSocket) -> None:
    # 클라이언트 메시지는 쓰지 않지만, 읽어야 연결 종료를 알 수 있다
    with contextlib.suppress(WebSocketDisconnect, RuntimeError):
        while True:
            await ws.receive_text()


async def _close(ws: WebSocket, code: int, reason: str) -> None:
    with contextlib.suppress(Exception):
        await ws.close(code=code, reason=reason)


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

async def _check_redis(r: redis.Redis) -> bool:
    try:
        return bool(await asyncio.wait_for(r.ping(), settings.redis_timeout_s))
    except Exception:
        return False


async def _check_mysql(pool) -> bool:
    async def ping() -> bool:
        async with pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute("SELECT 1")
            return (await cur.fetchone()) == (1,)

    try:
        return await asyncio.wait_for(ping(), settings.mysql_timeout_s)
    except Exception:
        return False


async def _read_runtime(r: redis.Redis) -> dict:
    async def read() -> dict:
        pipe = r.pipeline(transaction=False)
        pipe.hgetall("health:collector")
        pipe.hgetall("health:processor")
        pipe.mget([f"health:last_tick:{c}" for c in settings.codes])
        pipe.xlen(settings.stream_name)
        collector, processor, ticks, xlen = await pipe.execute()
        try:
            pending = (await r.xpending(settings.stream_name, GROUP))["pending"]
            groups = await r.xinfo_groups(settings.stream_name)
            lag = next((g.get("lag") for g in groups if g.get("name") == GROUP), None)
        except redis.ResponseError:  # 스트림·그룹이 아직 없을 때
            pending, lag = None, None
        return {
            "collector": collector or None,
            "processor": processor or None,
            "ticks": {c: int(t) if t else None for c, t in zip(settings.codes, ticks)},
            "xlen": xlen, "pending": pending, "lag": lag,
        }

    try:
        return await asyncio.wait_for(read(), settings.redis_timeout_s)
    except Exception:
        return {"collector": None, "processor": None,
                "ticks": dict.fromkeys(settings.codes), "xlen": None, "pending": None, "lag": None}


def _int(d: dict | None, k: str) -> int | None:
    return int(d[k]) if d and d.get(k) not in (None, "") else None


@app.get("/health", tags=["ops"], summary="상태 요약 (인증 없음)")
async def health(request: Request) -> JSONResponse:
    st = request.app.state
    redis_ok, mysql_ok = await asyncio.gather(_check_redis(st.redis), _check_mysql(st.db))
    rt = await _read_runtime(st.redis) if redis_ok else {
        "collector": None, "processor": None, "ticks": dict.fromkeys(settings.codes),
        "xlen": None, "pending": None, "lag": None,
    }

    now_ms = int(time.time() * 1000)
    inp = HealthInput(now_ms=now_ms, redis_ok=redis_ok, mysql_ok=mysql_ok,
                      collector=rt["collector"], processor=rt["processor"], last_ticks=rt["ticks"])
    status, reasons = evaluate(inp)

    col, proc = rt["collector"], rt["processor"]
    last_msg = _int(col, "last_msg_ts")
    last_commit = _int(proc, "last_commit_ms")
    hub: Hub = st.hub
    body = {
        "status": status,
        "reasons": reasons,
        "components": {"redis": "ok" if redis_ok else "error", "mysql": "ok" if mysql_ok else "error"},
        "collector": None if col is None else {
            "connected": col.get("connected") == "1",
            "last_msg_age_s": None if last_msg is None else round((now_ms - last_msg) / 1000, 1),
            "reconnect_count": _int(col, "reconnect_count"),
            "buffered": _int(col, "buffered"),
            "dropped": _int(col, "dropped"),
        },
        "last_tick_age_s": tick_ages(inp),
        "stream": {"length": rt["xlen"], "pending": rt["pending"], "lag": rt["lag"]},
        "processor": None if proc is None else {
            "late_count": _int(proc, "late_count"),
            "dup_count": _int(proc, "dup_count"),
            "commit_failing": proc.get("commit_failing") == "1",
            "last_commit_age_s": None if not last_commit else round((now_ms - last_commit) / 1000, 1),
        },
        "distribution": {
            "hub_connected": hub.connected,
            "subscribers": len(hub.subscribers),
            "conflated_count": hub.conflated_count,
            "dropped_clients": hub.dropped_clients,
        },
    }
    # DOWN이면 503: 로드밸런서·헬스체크가 바로 알아본다
    return JSONResponse(body, status_code=503 if status == "DOWN" else 200)
