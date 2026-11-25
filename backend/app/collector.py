"""수집기: 업비트 공개 WebSocket의 체결(trade)을 받아 Redis Stream `ticks`에 쌓는다.

구조 (HANDOFF §4, §6)
- feed 태스크:      WebSocket 수신 → 파싱 → 메모리 버퍼
- writer 태스크:    버퍼 → Redis XADD (pipeline). Redis 장애 동안에는 버퍼에 쌓아 둔다
- heartbeat 태스크: 1초마다 연결 상태를 health:collector에 기록

수신과 Redis 쓰기를 분리했기 때문에 Redis가 느리거나 죽어도 WebSocket 수신이 막히지 않는다.

실행: python -m app.collector
"""

import asyncio
import json
import logging
import random
import signal
import time
import uuid
from collections import deque
from decimal import Decimal

import redis.asyncio as redis
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidURI

from app.config import Settings, settings
from app.logging_setup import setup_logging
from app.redis_client import create_redis

log = logging.getLogger("collector")

# 스트림에 싣는 필드. 값은 모두 문자열이다(Redis Stream 값은 문자열).
TRADE_FIELDS = (
    "code",
    "trade_price",
    "trade_volume",
    "ask_bid",
    "trade_timestamp",
    "sequential_id",
    "stream_type",
)

HEALTH_KEY = "health:collector"
GAPS_KEY = "feed:gaps"


def now_ms() -> int:
    return time.time_ns() // 1_000_000


# ---------------------------------------------------------------------------
# 순수 함수 (tests/test_collector.py에서 검증)
# ---------------------------------------------------------------------------

def parse_trade(raw: str | bytes, recv_ts: int) -> dict[str, str] | None:
    """업비트 메시지를 스트림 필드로 바꾼다. 체결이 아니면 None.

    parse_float=Decimal: 가격·수량을 float로 읽으면 0.1 + 0.2 같은 오차가 생긴다.
    Decimal로 읽고 str()로 바꾸면 업비트가 보낸 자릿수가 그대로 남는다.
    """
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    msg = json.loads(raw, parse_float=Decimal)
    if not isinstance(msg, dict) or msg.get("type") != "trade":
        return None
    try:
        fields = {f: str(msg[f]) for f in TRADE_FIELDS}
    except KeyError:
        return None
    fields["recv_ts"] = str(recv_ts)  # 수신 지연(recv_ts - trade_timestamp) 측정용
    return fields


def backoff_delay(attempt: int, base: float, cap: float, rnd: float | None = None) -> float:
    """지수 백오프 + equal jitter. attempt 0부터 1, 2, 4 … cap초 구간에서 절반은 고정, 절반은 무작위.

    지터를 넣는 이유: 여러 클라이언트가 같은 순간 끊기면 같은 순간 재접속해 서버 요청 제한에 걸린다.
    절반을 고정하는 이유: 완전 무작위(full jitter)면 0초에 가까운 즉시 재접속이 나올 수 있다.
    """
    r = random.random() if rnd is None else rnd
    exp = min(cap, base * (2**attempt))
    return exp / 2 + r * exp / 2


class TickBuffer:
    """크기 제한이 있는 FIFO 버퍼. 가득 차면 가장 오래된 체결을 버리고 그 수를 센다."""

    def __init__(self, maxlen: int) -> None:
        self.maxlen = maxlen
        self._q: deque[dict[str, str]] = deque()
        self.dropped = 0

    def __len__(self) -> int:
        return len(self._q)

    def append(self, item: dict[str, str]) -> None:
        self._q.append(item)
        self._trim()

    def take(self, n: int) -> list[dict[str, str]]:
        """앞에서 최대 n건을 꺼낸다. 꺼낸 뒤에는 버퍼에 없으므로, 쓰는 도중 새 체결이 들어와도 섞이지 않는다."""
        n = min(n, len(self._q))
        return [self._q.popleft() for _ in range(n)]

    def requeue(self, items: list[dict[str, str]]) -> None:
        """쓰기에 실패한 묶음을 원래 순서대로 앞에 되돌린다."""
        self._q.extendleft(reversed(items))
        self._trim()

    def _trim(self) -> None:
        while len(self._q) > self.maxlen:
            self._q.popleft()
            self.dropped += 1


# ---------------------------------------------------------------------------
# 수집기
# ---------------------------------------------------------------------------

class Collector:
    def __init__(self, cfg: Settings, r: redis.Redis) -> None:
        self.cfg = cfg
        self.redis = r
        self.buffer = TickBuffer(cfg.buffer_max)
        self._has_data = asyncio.Event()

        self.connected = False
        self.last_msg_ts = 0
        self.reconnect_count = 0
        self.last_tick: dict[str, str] = {}
        self._disconnected_at: int | None = None  # 끊긴 구간 기록용

    # --- feed -------------------------------------------------------------

    def _subscribe_message(self) -> str:
        return json.dumps(
            [{"ticket": str(uuid.uuid4())}, {"type": "trade", "codes": list(self.cfg.codes)}]
        )

    def _on_message(self, raw: str | bytes) -> None:
        ts = now_ms()
        self.last_msg_ts = ts
        try:
            trade = parse_trade(raw, ts)
        except (ValueError, UnicodeDecodeError):
            log.warning("unparsable_message", extra={"fields": {"raw": str(raw)[:200]}})
            return
        if trade is None:
            log.warning("non_trade_message", extra={"fields": {"raw": str(raw)[:200]}})
            return
        self.last_tick[trade["code"]] = trade["trade_timestamp"]
        self.buffer.append(trade)
        self._has_data.set()

    async def run_feed(self) -> None:
        attempt = 0
        while True:
            connected_at: float | None = None
            reason = "unknown"
            try:
                async with connect(
                    self.cfg.upbit_ws_url,
                    ping_interval=self.cfg.ws_ping_interval_s,
                    ping_timeout=self.cfg.ws_ping_timeout_s,
                    open_timeout=10,
                    close_timeout=2,
                ) as ws:
                    await ws.send(self._subscribe_message())
                    connected_at = time.monotonic()
                    self.connected = True
                    await self._on_connected(attempt)

                    while True:
                        # 무수신 감시: ping이 통과해도 데이터가 안 오는 상태를 잡는다
                        raw = await asyncio.wait_for(ws.recv(), self.cfg.ws_idle_timeout_s)
                        self._on_message(raw)
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                reason = "idle_timeout" if connected_at is not None else "connect_timeout"
            except ConnectionClosed as e:
                # 예: "sent 1011 (internal error) keepalive ping timeout; no close frame received"
                reason = f"closed: {e}"
            except (OSError, InvalidHandshake, InvalidURI) as e:
                reason = f"{type(e).__name__}: {e}"
            except Exception as e:  # 예상 못 한 오류도 프로세스를 죽이지 않고 재연결한다
                log.exception("feed_unexpected_error")
                reason = f"{type(e).__name__}: {e}"
            finally:
                if self.connected:
                    self.connected = False
                    # 실제 데이터 공백은 끊김을 «감지한» 시각이 아니라 마지막으로 받은 시각부터다
                    self._disconnected_at = self.last_msg_ts or now_ms()

            # 충분히 오래 붙어 있었다면 일시적 장애가 끝난 것으로 보고 백오프를 초기화한다
            if connected_at is not None and time.monotonic() - connected_at >= self.cfg.backoff_reset_after_s:
                attempt = 0

            delay = backoff_delay(attempt, self.cfg.backoff_base_s, self.cfg.backoff_max_s)
            self.reconnect_count += 1
            log.warning(
                "reconnect_backoff",
                extra={"fields": {"reason": reason, "attempt": attempt, "delay_s": round(delay, 2)}},
            )
            attempt += 1
            await asyncio.sleep(delay)

    async def _on_connected(self, attempt: int) -> None:
        fields: dict = {"codes": list(self.cfg.codes), "after_attempts": attempt}
        if self._disconnected_at is not None:
            gap = {"from_ms": self._disconnected_at, "to_ms": now_ms()}
            gap["duration_s"] = round((gap["to_ms"] - gap["from_ms"]) / 1000, 1)
            fields["gap"] = gap
            self._disconnected_at = None
            # 끊긴 구간을 남겨 정합성 검증에서 «공백 구간 제외» 일치율을 낼 수 있게 한다
            try:
                await self.redis.lpush(GAPS_KEY, json.dumps(gap))
                await self.redis.ltrim(GAPS_KEY, 0, 999)
            except redis.RedisError:
                log.warning("gap_record_failed", extra={"fields": gap})
        log.info("connected", extra={"fields": fields})

    # --- writer -----------------------------------------------------------

    async def run_writer(self) -> None:
        failing_since: int | None = None
        retry_delay = 0.5
        while True:
            if not len(self.buffer):
                self._has_data.clear()
                await self._has_data.wait()

            batch = self.buffer.take(500)
            try:
                await self._xadd(batch)
            except (redis.RedisError, OSError) as e:
                self.buffer.requeue(batch)
                if failing_since is None:
                    failing_since = now_ms()
                    log.error("redis_write_failed", extra={"fields": {"error": f"{type(e).__name__}: {e}"}})
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 5.0)
                continue

            if failing_since is not None:
                log.info(
                    "redis_write_recovered",
                    extra={"fields": {
                        "outage_s": round((now_ms() - failing_since) / 1000, 1),
                        "buffered": len(self.buffer),
                        "dropped_total": self.buffer.dropped,
                    }},
                )
                failing_since = None
                retry_delay = 0.5

    async def _xadd(self, batch: list[dict[str, str]]) -> None:
        # transaction=False: 한 번의 왕복으로 보내되 MULTI/EXEC는 쓰지 않는다.
        # 일부만 성공하고 실패하면 재시도 때 같은 체결이 다시 들어갈 수 있다.
        # 이 중복은 가공 워커가 sequential_id로 걸러낸다(HANDOFF §7.2 5번).
        pipe = self.redis.pipeline(transaction=False)
        for fields in batch:
            pipe.xadd(self.cfg.stream_name, fields, maxlen=self.cfg.stream_maxlen, approximate=True)
        await pipe.execute()

    async def flush(self, timeout_s: float) -> None:
        """종료할 때 남은 버퍼를 최대한 내보낸다."""
        deadline = time.monotonic() + timeout_s
        while len(self.buffer) and time.monotonic() < deadline:
            batch = self.buffer.take(500)
            try:
                await self._xadd(batch)
            except (redis.RedisError, OSError):
                self.buffer.requeue(batch)
                break
        log.info("flushed", extra={"fields": {"remaining": len(self.buffer)}})

    # --- heartbeat --------------------------------------------------------

    async def run_heartbeat(self) -> None:
        while True:
            await asyncio.sleep(1)
            try:
                pipe = self.redis.pipeline(transaction=False)
                pipe.hset(HEALTH_KEY, mapping={
                    "connected": int(self.connected),
                    "last_msg_ts": self.last_msg_ts,
                    "reconnect_count": self.reconnect_count,
                    "buffered": len(self.buffer),
                    "dropped": self.buffer.dropped,
                    "updated_at": now_ms(),
                })
                # 수집기 프로세스가 죽으면 키가 사라진다 → API가 «수집기 없음»으로 판단할 수 있다
                pipe.expire(HEALTH_KEY, 10)
                for code, ts in self.last_tick.items():
                    pipe.set(f"health:last_tick:{code}", ts)
                await pipe.execute()
            except (redis.RedisError, OSError):
                pass  # 쓰기 실패는 writer가 로그로 남긴다. 여기서는 조용히 넘긴다


async def main() -> int:
    setup_logging(settings.log_level)
    r = create_redis(settings)
    collector = Collector(settings, r)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows에서 직접 실행할 때
            pass

    tasks = [
        asyncio.create_task(collector.run_feed(), name="feed"),
        asyncio.create_task(collector.run_writer(), name="writer"),
        asyncio.create_task(collector.run_heartbeat(), name="heartbeat"),
    ]
    stop_task = asyncio.create_task(stop.wait(), name="stop")
    log.info("collector_start", extra={"fields": {"codes": list(settings.codes)}})

    done, _ = await asyncio.wait([stop_task, *tasks], return_when=asyncio.FIRST_COMPLETED)

    exit_code = 0
    for t in done:
        if t is not stop_task:
            # 어느 태스크든 끝났다면 버그다. 로그를 남기고 비정상 종료해 컨테이너 재시작에 맡긴다
            log.error("task_exited", extra={"fields": {"task": t.get_name()}}, exc_info=t.exception())
            exit_code = 1

    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await collector.flush(timeout_s=5)
    await r.aclose()
    log.info("collector_stop")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
