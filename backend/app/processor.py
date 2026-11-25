"""가공 워커: Redis Stream `ticks` → 1분봉 집계 → MySQL, 최신가 → Redis (HANDOFF §7.2).

정확히 한 번 반영의 근거
- 분봉 upsert와 processor_offset 갱신을 «한 트랜잭션»으로 커밋한 뒤에 XACK한다.
- 커밋 후 ACK 전에 죽으면 그 메시지들이 pending으로 다시 오지만, stream ID ≤ last_id라서 건너뛴다.
- 커밋 전에 죽으면 DB에는 이전 상태만 있고, 재시작 때 그 상태를 불러와 이어서 집계한다.
- upsert는 메모리 분봉의 «절댓값»으로 덮어쓴다(volume = new.volume). 더하지 않는다.
consumer group은 이 보장에 필요하지 않다. pending 수를 적체 지표로 쓰고, 나중에 종목별로 워커를
나눌 때를 대비해 둔다.

실행: python -m app.processor
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import time
from datetime import UTC, datetime

import aiomysql
import redis.asyncio as redis

from app.aggregator import MINUTE_MS, Aggregator, Candle, Result, Trade
from app.config import Settings, settings
from app.db import create_pool
from app.logging_setup import setup_logging
from app.redis_client import create_redis

log = logging.getLogger("processor")

GROUP = "processor"
CONSUMER = "processor-1"  # 고정값. hostname을 쓰면 컨테이너를 다시 만들 때 pending을 못 찾는다
READ_COUNT = 500
FLUSH_INTERVAL_S = 1.0
RESTORE_SID_COUNT = 5000
HEALTH_KEY = "health:processor"
LATEST_KEY = "quotes:latest"
QUOTES_CHANNEL = "quotes"
CANDLES_CHANNEL = "candles"


# ---------------------------------------------------------------------------
# 변환 함수
# ---------------------------------------------------------------------------

def parse_stream_id(sid: str) -> tuple[int, int]:
    """"1795609314141-2" → (1795609314141, 2). 문자열로 비교하면 자릿수가 다를 때 틀린다."""
    ms, _, seq = sid.partition("-")
    return int(ms), int(seq or 0)


def ms_to_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, UTC).replace(tzinfo=None)


def dt_to_ms(dt: datetime) -> int:
    return int(dt.replace(tzinfo=UTC).timestamp() * 1000)


def quote_json(t: Trade, ask_bid: str | None = None) -> str:
    # 가격·수량·sid는 문자열: 정밀도 보존, sid는 2^53을 넘어 JS 숫자로 받으면 깨진다
    return json.dumps({
        "code": t.code,
        "price": str(t.price),
        "volume": str(t.volume),
        "ts": t.ts,
        "sid": str(t.sid),
        "ask_bid": ask_bid,
    })


def candle_json(c: Candle) -> str:
    return json.dumps({
        "code": c.code,
        "bucket": c.bucket,
        "open": str(c.open), "high": str(c.high), "low": str(c.low), "close": str(c.close),
        "volume": str(c.volume), "trade_count": c.trade_count,
    })


UPSERT_CANDLE = """
INSERT INTO candle_1m
    (code, bucket_start, open, high, low, close, volume, trade_count,
     open_ts, open_sid, close_ts, close_sid)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) AS new
ON DUPLICATE KEY UPDATE
    open = new.open, high = new.high, low = new.low, close = new.close,
    volume = new.volume, trade_count = new.trade_count,
    open_ts = new.open_ts, open_sid = new.open_sid,
    close_ts = new.close_ts, close_sid = new.close_sid
"""

UPSERT_OFFSET = """
INSERT INTO processor_offset (stream_name, last_id) VALUES (%s, %s) AS new
ON DUPLICATE KEY UPDATE last_id = new.last_id
"""

# 종목별 최신 분봉 기준 몇 분 전까지 불러온다. late_ms(2분)를 덮도록 3분.
LOAD_RECENT_CANDLES = """
SELECT c.code, c.bucket_start, c.open, c.high, c.low, c.close, c.volume, c.trade_count,
       c.open_ts, c.open_sid, c.close_ts, c.close_sid
FROM candle_1m c
JOIN (SELECT code, MAX(bucket_start) AS mb FROM candle_1m GROUP BY code) m
  ON c.code = m.code AND c.bucket_start >= m.mb - INTERVAL 3 MINUTE
"""


class Processor:
    def __init__(self, cfg: Settings, r: redis.Redis, pool: aiomysql.Pool) -> None:
        self.cfg = cfg
        self.redis = r
        self.pool = pool
        self.stream = cfg.stream_name
        self.agg = Aggregator(late_ms=2 * MINUTE_MS)

        self.last_id = (0, 0)           # DB에 커밋된 마지막 stream ID
        self.read_upto: tuple[int, int] | None = None  # 메모리에 반영한 마지막 stream ID
        self.to_ack: list[str] = []
        self.ask_bid: dict[str, str] = {}
        self.quotes_changed: set[str] = set()
        self.processed = 0
        self.skipped_offset = 0
        self.bad_messages = 0
        self.last_flush_at = time.monotonic()
        self.last_commit_ms = 0
        self.commit_failing = False

    # --- 시작 -----------------------------------------------------------------

    async def start(self) -> None:
        try:
            await self.redis.xgroup_create(self.stream, GROUP, id="0", mkstream=True)
            log.info("group_created", extra={"fields": {"stream": self.stream, "group": GROUP}})
        except redis.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

        async with self.pool.acquire() as conn, conn.cursor() as cur:
            await cur.execute(
                "SELECT last_id FROM processor_offset WHERE stream_name = %s", (self.stream,)
            )
            row = await cur.fetchone()
            if row:
                self.last_id = parse_stream_id(row[0])
            await cur.execute(LOAD_RECENT_CANDLES)
            rows = await cur.fetchall()
            await conn.commit()

        for r in rows:
            self.agg.load_candle(Candle(
                code=r[0], bucket=dt_to_ms(r[1]),
                open=r[2], high=r[3], low=r[4], close=r[5], volume=r[6], trade_count=r[7],
                open_ts=r[8], open_sid=r[9], close_ts=r[10], close_sid=r[11],
            ))

        # 중복 제거 집합 복원. «이미 DB에 반영된»(ID ≤ last_id) 체결만 넣는다.
        # 아직 반영 안 된 체결을 넣으면 곧 다시 처리할 때 중복으로 오인해 버리게 된다.
        restored = 0
        for entry_id, fields in await self.redis.xrevrange(self.stream, "+", "-", count=RESTORE_SID_COUNT):
            if parse_stream_id(entry_id) <= self.last_id and "sequential_id" in fields:
                self.agg.remember_sid(fields["code"], int(fields["sequential_id"]))
                restored += 1

        log.info("processor_start", extra={"fields": {
            "last_id": "%d-%d" % self.last_id,
            "candles_loaded": len(rows),
            "sids_restored": restored,
        }})

    # --- 읽기 -----------------------------------------------------------------

    async def run(self, stop: asyncio.Event) -> None:
        # 1) 이전 실행에서 받았지만 ACK 못 한 메시지(pending)부터 처리
        start = "0"
        pending_total = 0
        while not stop.is_set():
            res = await self.redis.xreadgroup(GROUP, CONSUMER, {self.stream: start}, count=READ_COUNT)
            entries = res[0][1] if res else []
            if not entries:
                break
            pending_total += len(entries)
            self._handle(entries)
            start = entries[-1][0]
            await self._maybe_flush()
        log.info("pending_replayed", extra={"fields": {"count": pending_total}})

        # 2) 새 메시지
        while not stop.is_set():
            if self.commit_failing:
                # 백프레셔: DB에 못 쓰는 동안 더 읽지 않는다. 데이터는 스트림에 남아 있고,
                # 메모리에 끝없이 쌓다가 워커가 죽는 것보다 안전하다.
                await asyncio.sleep(1)
                await self.flush()
                continue
            res = await self.redis.xreadgroup(
                GROUP, CONSUMER, {self.stream: ">"}, count=READ_COUNT, block=1000
            )
            if res:
                self._handle(res[0][1])
                await self._publish_quotes()
            await self._maybe_flush()

        await self.flush()

    def _handle(self, entries: list[tuple[str, dict[str, str]]]) -> None:
        for entry_id, fields in entries:
            self.to_ack.append(entry_id)
            sid = parse_stream_id(entry_id)
            if sid <= self.last_id:
                # 크래시 직전 DB에는 반영됐지만 ACK 전에 죽은 메시지
                self.skipped_offset += 1
                continue
            self.read_upto = sid
            try:
                trade = Trade.from_fields(fields)
            except (KeyError, ValueError, ArithmeticError):
                self.bad_messages += 1
                log.warning("bad_message", extra={"fields": {"id": entry_id, "fields": fields}})
                continue
            result = self.agg.add(trade)
            self.processed += 1
            if result is Result.APPLIED:
                self.ask_bid[trade.code] = fields.get("ask_bid", "")
                self.quotes_changed.add(trade.code)
            elif result is Result.LATE:
                log.info("late_trade", extra={"fields": {
                    "code": trade.code, "ts": trade.ts, "watermark": self.agg.watermark(trade.code),
                }})

    # --- 반영 -----------------------------------------------------------------

    async def _maybe_flush(self) -> None:
        if time.monotonic() - self.last_flush_at >= FLUSH_INTERVAL_S:
            await self.flush()

    async def flush(self) -> None:
        self.last_flush_at = time.monotonic()
        dirty = self.agg.take_dirty()
        new_last = self.read_upto if self.read_upto and self.read_upto > self.last_id else None

        if dirty or new_last:
            try:
                await asyncio.wait_for(self._commit(dirty, new_last), self.cfg.mysql_timeout_s * 2)
            except Exception as e:
                # 커밋 실패: 메모리 상태는 그대로 두고 다음 주기에 같은 절댓값으로 다시 쓴다. ACK하지 않는다.
                self.agg.mark_dirty(dirty)
                if not self.commit_failing:
                    log.error("commit_failed", extra={"fields": {"error": f"{type(e).__name__}: {e}"}})
                self.commit_failing = True
                await self._write_health()
                return
            if self.commit_failing:
                log.info("commit_recovered")
                self.commit_failing = False
            if new_last:
                self.last_id = new_last
            self.last_commit_ms = int(time.time() * 1000)

        # 커밋이 끝난 뒤에만 ACK한다
        if self.to_ack:
            ids, self.to_ack = self.to_ack, []
            try:
                await self.redis.xack(self.stream, GROUP, *ids)
            except redis.RedisError as e:
                # ACK 실패는 괜찮다: 다시 배달되더라도 ID ≤ last_id라 건너뛴다
                log.warning("ack_failed", extra={"fields": {"error": str(e), "count": len(ids)}})

        if dirty:
            try:
                pipe = self.redis.pipeline(transaction=False)
                for c in dirty:
                    pipe.publish(CANDLES_CHANNEL, candle_json(c))
                await pipe.execute()
            except redis.RedisError:
                pass

        self.agg.evict()
        await self._write_health()

    async def _commit(self, dirty: list[Candle], new_last: tuple[int, int] | None) -> None:
        async with self.pool.acquire() as conn:
            try:
                async with conn.cursor() as cur:
                    if dirty:
                        await cur.executemany(UPSERT_CANDLE, [
                            (c.code, ms_to_dt(c.bucket), c.open, c.high, c.low, c.close,
                             c.volume, c.trade_count, c.open_ts, c.open_sid, c.close_ts, c.close_sid)
                            for c in dirty
                        ])
                    if new_last:
                        await cur.execute(UPSERT_OFFSET, (self.stream, "%d-%d" % new_last))
                await conn.commit()
            except BaseException:
                await conn.rollback()
                raise

    async def _publish_quotes(self) -> None:
        if not self.quotes_changed:
            return
        codes, self.quotes_changed = self.quotes_changed, set()
        try:
            pipe = self.redis.pipeline(transaction=False)
            for code in codes:
                payload = quote_json(self.agg.latest[code], self.ask_bid.get(code))
                pipe.hset(LATEST_KEY, code, payload)
                pipe.publish(QUOTES_CHANNEL, payload)
            await pipe.execute()
        except redis.RedisError as e:
            log.warning("publish_failed", extra={"fields": {"error": str(e)}})

    async def _write_health(self) -> None:
        try:
            pipe = self.redis.pipeline(transaction=False)
            pipe.hset(HEALTH_KEY, mapping={
                "last_id": "%d-%d" % self.last_id,
                "processed": self.processed,
                "late_count": self.agg.late_count,
                "dup_count": self.agg.dup_count,
                "skipped_offset": self.skipped_offset,
                "bad_messages": self.bad_messages,
                "candles_in_memory": len(self.agg.candles),
                "last_commit_ms": self.last_commit_ms,
                "commit_failing": int(self.commit_failing),
                "updated_at": int(time.time() * 1000),
            })
            pipe.expire(HEALTH_KEY, 10)
            await pipe.execute()
        except redis.RedisError:
            pass


async def main() -> int:
    setup_logging(settings.log_level)
    # XREADGROUP BLOCK 1초를 기다려야 하므로 Redis 소켓 타임아웃을 API(0.5초)보다 길게 둔다
    r = create_redis(settings, socket_timeout=5)
    pool = await create_pool(settings, autocommit=False)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass

    p = Processor(settings, r, pool)
    exit_code = 0
    try:
        await p.start()
        await p.run(stop)
    except Exception:
        log.exception("processor_crashed")
        exit_code = 1
    finally:
        pool.close()
        await pool.wait_closed()
        await r.aclose()
        log.info("processor_stop", extra={"fields": {"processed": p.processed}})
    return exit_code


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
