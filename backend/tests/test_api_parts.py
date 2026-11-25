import asyncio
import json

from app.auth import hash_key, rate_window
from app.health import HealthInput, evaluate
from app.stream_hub import Hub, Subscriber

NOW = 1_795_610_000_000


def inp(**kw) -> HealthInput:
    base = dict(
        now_ms=NOW, redis_ok=True, mysql_ok=True,
        collector={"connected": "1"}, processor={"commit_failing": "0"},
        last_ticks={"KRW-BTC": NOW - 1_000, "KRW-DOGE": NOW - 300_000},
    )
    base.update(kw)
    return HealthInput(**base)


class TestHealth:
    def test_ok_even_if_one_code_is_quiet(self):
        # DOGE는 5분째 체결이 없지만 BTC가 1초 전에 체결됐으므로 OK
        assert evaluate(inp()) == ("OK", [])

    def test_degraded_after_10s(self):
        status, reasons = evaluate(inp(last_ticks={"KRW-BTC": NOW - 15_000}))
        assert status == "DEGRADED" and reasons == ["no_ticks_for_15s"]

    def test_down_after_60s(self):
        status, _ = evaluate(inp(last_ticks={"KRW-BTC": NOW - 61_000}))
        assert status == "DOWN"

    def test_down_when_storage_unreachable(self):
        status, reasons = evaluate(inp(mysql_ok=False))
        assert status == "DOWN" and "mysql_unreachable" in reasons

    def test_collector_reconnecting_is_degraded(self):
        status, reasons = evaluate(inp(collector={"connected": "0"}))
        assert status == "DEGRADED" and reasons == ["collector_reconnecting"]

    def test_missing_collector_and_processor(self):
        status, reasons = evaluate(inp(collector=None, processor=None))
        assert status == "DEGRADED"
        assert reasons == ["collector_missing", "processor_missing"]

    def test_no_ticks_at_all_is_down(self):
        assert evaluate(inp(last_ticks={"KRW-BTC": None}))[0] == "DOWN"


class TestRateWindow:
    def test_window_and_retry_after(self):
        assert rate_window(120.0) == (2, 60)
        assert rate_window(179.2) == (2, 1)
        assert rate_window(150.5) == (2, 30)

    def test_hash_is_sha512_hex(self):
        h = hash_key("rqp_test")
        assert len(h) == 128 and int(h, 16) >= 0


class TestConflation:
    def test_keeps_only_latest_per_code_and_counts(self):
        sub = Subscriber({"KRW-BTC", "KRW-ETH"})
        for p in ("1", "2", "3"):
            sub.offer("quote", "KRW-BTC", p)
        sub.offer("quote", "KRW-ETH", "e1")
        sub.offer("candle", "KRW-BTC", "c1")
        sub.offer("quote", "KRW-XRP", "x")  # 구독하지 않은 종목
        batch = asyncio.run(sub.next_batch())
        assert sorted(batch) == ["3", "c1", "e1"]
        assert sub.conflated == 2

    def test_slow_subscriber_does_not_affect_fast_one(self):
        hub = Hub(r=None)  # type: ignore[arg-type]
        slow, fast = Subscriber({"KRW-BTC"}), Subscriber({"KRW-BTC"})
        hub.register(1, slow)
        hub.register(2, fast)

        async def scenario():
            got = []
            for i in range(100):
                hub.dispatch("quotes", json.dumps({"code": "KRW-BTC", "price": str(i)}))
                got.extend(await fast.next_batch())  # fast는 매번 읽는다
            return got

        got = asyncio.run(scenario())
        assert len(got) == 100                        # fast는 100건 모두 받는다
        slow_batch = asyncio.run(slow.next_batch())   # slow는 한 번도 안 읽었다
        assert len(slow_batch) == 1                   # 버퍼는 1건으로 고정
        assert json.loads(slow_batch[0])["price"] == "99"  # 그 1건은 최신값
        assert hub.conflated_count == 99

    def test_unregister_keeps_conflated_total(self):
        hub = Hub(r=None)  # type: ignore[arg-type]
        sub = Subscriber({"KRW-BTC"})
        hub.register(7, sub)
        sub.offer("quote", "KRW-BTC", "a")
        sub.offer("quote", "KRW-BTC", "b")
        hub.unregister(7, sub)
        assert hub.conflated_count == 1 and 7 not in hub.connections
