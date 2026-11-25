"""체결 → 1분봉 집계. I/O가 없는 순수 로직이다 (HANDOFF §7.2 6~7번).

규칙
- 분봉은 trade_timestamp(체결 시각, UTC ms)로 정한다. 도착 순서나 수신 시각은 쓰지 않는다.
- open  = (trade_timestamp, sequential_id)가 가장 작은 체결의 가격
- close = (trade_timestamp, sequential_id)가 가장 큰 체결의 가격
  → 순서가 뒤바뀌어 도착해도, 같은 밀리초에 체결이 여러 건이어도 결과가 같다.
- 같은 sequential_id는 한 번만 반영한다(재구독 SNAPSHOT, 수집기 재시도 중복).
- 종목별 watermark = 지금까지 본 최대 trade_timestamp − late_ms. 이보다 이른 체결은 버린다.
  벽시계가 아니라 체결 시각 기준이라, 워커가 몇 분 멈췄다 살아나도 밀린 체결이 버려지지 않는다.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, replace
from decimal import Decimal
from enum import Enum

MINUTE_MS = 60_000


def bucket_of(ts_ms: int) -> int:
    return ts_ms - ts_ms % MINUTE_MS


@dataclass(frozen=True)
class Trade:
    code: str
    price: Decimal
    volume: Decimal
    ts: int   # trade_timestamp (ms)
    sid: int  # sequential_id

    @classmethod
    def from_fields(cls, f: dict[str, str]) -> Trade:
        return cls(
            code=f["code"],
            price=Decimal(f["trade_price"]),
            volume=Decimal(f["trade_volume"]),
            ts=int(f["trade_timestamp"]),
            sid=int(f["sequential_id"]),
        )

    @property
    def order_key(self) -> tuple[int, int]:
        return (self.ts, self.sid)


@dataclass
class Candle:
    code: str
    bucket: int  # 분 시작 시각 (UTC ms)
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    trade_count: int
    open_ts: int
    open_sid: int
    close_ts: int
    close_sid: int

    @classmethod
    def first(cls, t: Trade) -> Candle:
        return cls(
            code=t.code, bucket=bucket_of(t.ts),
            open=t.price, high=t.price, low=t.price, close=t.price,
            volume=t.volume, trade_count=1,
            open_ts=t.ts, open_sid=t.sid, close_ts=t.ts, close_sid=t.sid,
        )

    def apply(self, t: Trade) -> None:
        if t.price > self.high:
            self.high = t.price
        if t.price < self.low:
            self.low = t.price
        if t.order_key < (self.open_ts, self.open_sid):
            self.open, self.open_ts, self.open_sid = t.price, t.ts, t.sid
        if t.order_key > (self.close_ts, self.close_sid):
            self.close, self.close_ts, self.close_sid = t.price, t.ts, t.sid
        self.volume += t.volume
        self.trade_count += 1


class Result(Enum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"
    LATE = "late"


class SidWindow:
    """종목별 최근 sequential_id를 크기 제한을 두고 기억한다(오래된 것부터 잊음)."""

    def __init__(self, size: int) -> None:
        self._order: deque[int] = deque()
        self._set: set[int] = set()
        self.size = size

    def __contains__(self, sid: int) -> bool:
        return sid in self._set

    def add(self, sid: int) -> None:
        if sid in self._set:
            return
        self._order.append(sid)
        self._set.add(sid)
        if len(self._order) > self.size:
            self._set.discard(self._order.popleft())


class Aggregator:
    def __init__(self, late_ms: int = 2 * MINUTE_MS, dedup_size: int = 5000) -> None:
        self.late_ms = late_ms
        self.dedup_size = dedup_size
        self.candles: dict[tuple[str, int], Candle] = {}
        self.max_ts: dict[str, int] = {}
        self.latest: dict[str, Trade] = {}  # 종목별 최신 체결 (시각 기준)
        self._seen: dict[str, SidWindow] = {}
        self._dirty: set[tuple[str, int]] = set()
        self.late_count = 0
        self.dup_count = 0

    # --- 복원 (워커 재시작) -------------------------------------------------

    def load_candle(self, c: Candle) -> None:
        """DB에 저장된 분봉을 메모리로 불러온다. watermark도 함께 복원한다."""
        self.candles[(c.code, c.bucket)] = replace(c)
        self.max_ts[c.code] = max(self.max_ts.get(c.code, c.close_ts), c.close_ts)

    def remember_sid(self, code: str, sid: int) -> None:
        """이미 DB에 반영된 체결의 sid를 중복 제거 집합에 넣는다."""
        self._window(code).add(sid)

    # --- 집계 ---------------------------------------------------------------

    def watermark(self, code: str) -> int | None:
        m = self.max_ts.get(code)
        return None if m is None else m - self.late_ms

    def add(self, t: Trade) -> Result:
        window = self._window(t.code)
        if t.sid in window:
            self.dup_count += 1
            return Result.DUPLICATE

        wm = self.watermark(t.code)
        if wm is not None and t.ts < wm:
            self.late_count += 1
            return Result.LATE

        window.add(t.sid)
        key = (t.code, bucket_of(t.ts))
        candle = self.candles.get(key)
        if candle is None:
            self.candles[key] = Candle.first(t)
        else:
            candle.apply(t)
        self._dirty.add(key)

        if t.ts > self.max_ts.get(t.code, -1):
            self.max_ts[t.code] = t.ts
        cur = self.latest.get(t.code)
        if cur is None or t.order_key > cur.order_key:
            self.latest[t.code] = t
        return Result.APPLIED

    # --- 반영 ---------------------------------------------------------------

    def take_dirty(self) -> list[Candle]:
        """마지막 반영 이후 바뀐 분봉의 사본. DB 쓰기에 실패하면 mark_dirty로 되돌린다."""
        out = [replace(self.candles[k]) for k in sorted(self._dirty) if k in self.candles]
        self._dirty.clear()
        return out

    def mark_dirty(self, candles: list[Candle]) -> None:
        self._dirty.update((c.code, c.bucket) for c in candles)

    def evict(self) -> int:
        """watermark 밖으로 밀려나 더는 바뀔 수 없는 분봉을 메모리에서 내린다(아직 반영 안 된 것은 남긴다)."""
        gone = [
            k for k, c in self.candles.items()
            if k not in self._dirty
            and (wm := self.watermark(c.code)) is not None
            and c.bucket + MINUTE_MS <= wm
        ]
        for k in gone:
            del self.candles[k]
        return len(gone)

    def _window(self, code: str) -> SidWindow:
        w = self._seen.get(code)
        if w is None:
            w = self._seen[code] = SidWindow(self.dedup_size)
        return w
