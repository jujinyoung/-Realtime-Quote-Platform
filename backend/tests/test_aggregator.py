"""HANDOFF §7.2 «pytest로 고정할 경우»를 그대로 옮긴 테스트."""

import random
from dataclasses import replace
from decimal import Decimal as D

from app.aggregator import MINUTE_MS, Aggregator, Candle, Result, Trade, bucket_of

T0 = 1_795_609_080_000  # 분 경계 (2026-11-25 12:18:00 UTC)
assert T0 % MINUTE_MS == 0


def tr(ts_off: int, price: str, vol: str = "1", sid: int | None = None, code: str = "KRW-BTC") -> Trade:
    ts = T0 + ts_off
    return Trade(code=code, price=D(price), volume=D(vol), ts=ts, sid=sid if sid is not None else ts * 10)


def only_candle(agg: Aggregator, code: str = "KRW-BTC", bucket: int = T0) -> Candle:
    return agg.candles[(code, bucket)]


def test_basic_ohlcv():
    agg = Aggregator()
    for t in [tr(1_000, "100", "1"), tr(2_000, "105", "2"), tr(3_000, "95", "0.5"), tr(4_000, "101", "1.5")]:
        assert agg.add(t) is Result.APPLIED
    c = only_candle(agg)
    assert (c.open, c.high, c.low, c.close) == (D("100"), D("105"), D("95"), D("101"))
    assert c.volume == D("5.0")
    assert c.trade_count == 4


def test_duplicate_sid_applied_once():
    agg = Aggregator()
    t = tr(1_000, "100", "1")
    assert agg.add(t) is Result.APPLIED
    # 재구독 SNAPSHOT으로 같은 체결이 다시 온다
    assert agg.add(t) is Result.DUPLICATE
    c = only_candle(agg)
    assert c.volume == D("1") and c.trade_count == 1
    assert agg.dup_count == 1


def test_out_of_order_arrival_open_close_by_time():
    agg = Aggregator()
    # 도착 순서: 3초 → 1초 → 5초 → 2초
    for t in [tr(3_000, "103"), tr(1_000, "101"), tr(5_000, "105"), tr(2_000, "102")]:
        agg.add(t)
    c = only_candle(agg)
    assert c.open == D("101") and c.open_ts == T0 + 1_000
    assert c.close == D("105") and c.close_ts == T0 + 5_000


def test_same_millisecond_tie_broken_by_sid():
    agg = Aggregator()
    # 같은 밀리초 체결 3건. sid가 큰 쪽이 나중 체결
    agg.add(tr(1_000, "200", sid=12))
    agg.add(tr(1_000, "100", sid=10))
    agg.add(tr(1_000, "300", sid=11))
    c = only_candle(agg)
    assert c.open == D("100") and c.open_sid == 10
    assert c.close == D("200") and c.close_sid == 12


def test_late_trade_dropped_by_event_time_watermark():
    agg = Aggregator(late_ms=2 * MINUTE_MS)
    agg.add(tr(5 * MINUTE_MS, "100"))                    # 최대 체결 시각 = T0+5분
    assert agg.add(tr(3 * MINUTE_MS + 1, "90")) is Result.APPLIED   # watermark(T0+3분) 이후 → 반영
    assert agg.add(tr(3 * MINUTE_MS - 1, "80")) is Result.LATE      # watermark 이전 → 버림
    assert agg.late_count == 1
    assert (("KRW-BTC", T0 + 2 * MINUTE_MS)) not in agg.candles


def test_watermark_is_per_code():
    agg = Aggregator(late_ms=2 * MINUTE_MS)
    agg.add(tr(10 * MINUTE_MS, "100", code="KRW-BTC"))
    # BTC가 10분까지 갔어도 거래가 뜸한 DOGE의 1분 체결은 늦은 게 아니다
    assert agg.add(tr(1 * MINUTE_MS, "0.1", code="KRW-DOGE")) is Result.APPLIED


def test_long_pause_does_not_drop_backlog():
    """워커가 몇 분 멈췄다가 밀린 체결을 한꺼번에 처리해도 버리지 않는다(벽시계를 쓰지 않으므로)."""
    agg = Aggregator(late_ms=2 * MINUTE_MS)
    backlog = [tr(i * 1_000, "100") for i in range(10 * 60)]  # 10분 분량
    results = [agg.add(t) for t in backlog]
    assert all(r is Result.APPLIED for r in results)
    assert agg.late_count == 0


def test_bucket_boundary():
    agg = Aggregator()
    agg.add(tr(MINUTE_MS - 1, "1"))  # 12:18:59.999
    agg.add(tr(MINUTE_MS, "2"))      # 12:19:00.000
    assert only_candle(agg, bucket=T0).close == D("1")
    assert only_candle(agg, bucket=T0 + MINUTE_MS).open == D("2")
    assert bucket_of(T0 + MINUTE_MS - 1) == T0


def test_reprocessing_same_input_gives_same_candles():
    trades = [tr(i * 700, str(100 + i % 7), "0.1") for i in range(300)]
    a = Aggregator()
    for t in trades:
        a.add(t)
    b = Aggregator()
    for t in trades + trades:  # 같은 입력이 두 번 들어온다
        b.add(t)
    assert a.take_dirty() == b.take_dirty()


def test_shuffled_input_gives_same_candles():
    trades = [tr(i * 700, str(100 + i % 7), "0.1") for i in range(300)]
    a = Aggregator()
    for t in trades:
        a.add(t)
    shuffled = trades[:]
    random.Random(42).shuffle(shuffled)
    # 순서가 섞이면 watermark가 앞서 나가 늦은 체결로 버려질 수 있으므로, 이 테스트는 늦은 판정을 끈다
    b = Aggregator(late_ms=10**12)
    for t in shuffled:
        b.add(t)
    assert a.take_dirty() == b.take_dirty()


def test_restart_from_db_state_equals_uninterrupted_run():
    """크래시 모델: 앞부분을 처리해 DB에 반영 → 새 워커가 DB 분봉 + 반영된 sid를 복원 → 나머지 처리.
    결과가 한 번도 안 죽은 워커와 같아야 한다(거래량 이중 합산 없음)."""
    trades = [tr(i * 900, str(100 + i % 11), "0.3") for i in range(400)]
    cut = 250

    full = Aggregator()
    for t in trades:
        full.add(t)

    first = Aggregator()
    for t in trades[:cut]:
        first.add(t)
    db_rows = {(c.code, c.bucket): c for c in first.take_dirty()}  # DB에 커밋된 상태

    second = Aggregator()
    for c in db_rows.values():
        second.load_candle(c)
    for t in trades[:cut]:
        second.remember_sid(t.code, t.sid)
    # 크래시 직전 일부는 DB에 반영됐지만 ACK되지 않아 다시 배달된다
    for t in trades[cut - 20:]:
        second.add(t)
    for c in second.take_dirty():
        db_rows[(c.code, c.bucket)] = c

    expected = {(c.code, c.bucket): c for c in full.take_dirty()}
    assert db_rows == expected


def test_take_dirty_and_mark_dirty_on_failed_commit():
    agg = Aggregator()
    agg.add(tr(1_000, "100"))
    batch = agg.take_dirty()
    assert len(batch) == 1 and agg.take_dirty() == []
    agg.mark_dirty(batch)  # DB 커밋 실패 → 다음 반영 때 다시 쓴다
    assert agg.take_dirty() == batch


def test_take_dirty_returns_copies():
    agg = Aggregator()
    agg.add(tr(1_000, "100", "1"))
    snap = agg.take_dirty()[0]
    agg.add(tr(2_000, "100", "1"))
    assert snap.volume == D("1")  # 이미 꺼낸 사본은 이후 집계에 영향받지 않는다


def test_evict_keeps_dirty_and_recent():
    agg = Aggregator(late_ms=2 * MINUTE_MS)
    agg.add(tr(0, "1"))
    agg.take_dirty()
    agg.add(tr(10 * MINUTE_MS, "2"))  # watermark = T0+8분
    assert agg.evict() == 1           # T0 분봉은 더 바뀔 수 없다
    assert ("KRW-BTC", T0) not in agg.candles
    assert ("KRW-BTC", T0 + 10 * MINUTE_MS) in agg.candles  # 아직 반영 안 됐고 최신이다


def test_latest_quote_by_time_not_arrival():
    agg = Aggregator()
    agg.add(tr(2_000, "200"))
    agg.add(tr(1_000, "100"))  # 늦게 도착한 더 이른 체결
    assert agg.latest["KRW-BTC"].price == D("200")


def test_load_candle_restores_watermark():
    agg = Aggregator(late_ms=2 * MINUTE_MS)
    c = Candle.first(tr(5 * MINUTE_MS, "100"))
    agg.load_candle(replace(c))
    assert agg.watermark("KRW-BTC") == T0 + 3 * MINUTE_MS
