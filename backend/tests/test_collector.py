import json

import pytest

from app.collector import TickBuffer, backoff_delay, parse_trade

# 2026-11-25 실제 업비트 응답에서 가져온 메시지 (바이너리 프레임)
SNAPSHOT_BTC = (
    b'{"type":"trade","code":"KRW-BTC","timestamp":1795609107946,"trade_date":"2026-11-25",'
    b'"trade_time":"12:18:27","trade_timestamp":1795609107904,"trade_price":79719000.00000000,'
    b'"trade_volume":0.00125311,"ask_bid":"BID","prev_closing_price":81441000.00000000,'
    b'"change":"FALL","change_price":1722000.00000000,"sequential_id":17956091079040000,'
    b'"best_ask_price":79719000,"best_ask_size":0.03874689,"best_bid_price":79701000,'
    b'"best_bid_size":0.01519878,"stream_type":"SNAPSHOT"}'
)


class TestParseTrade:
    def test_bytes_frame_keeps_exact_digits(self):
        t = parse_trade(SNAPSHOT_BTC, recv_ts=1795609108000)
        assert t == {
            "code": "KRW-BTC",
            "trade_price": "79719000.00000000",
            "trade_volume": "0.00125311",
            "ask_bid": "BID",
            "trade_timestamp": "1795609107904",
            # 2^53을 넘는 정수. float를 거치면 끝자리가 깨진다
            "sequential_id": "17956091079040000",
            "stream_type": "SNAPSHOT",
            "recv_ts": "1795609108000",
        }

    def test_float_would_lose_precision_but_decimal_does_not(self):
        raw = json.dumps({
            "type": "trade", "code": "KRW-DOGE", "trade_timestamp": 1, "sequential_id": 1,
            "ask_bid": "ASK", "stream_type": "REALTIME",
        })[:-1] + ',"trade_price":0.1,"trade_volume":0.20000001}'
        t = parse_trade(raw, recv_ts=2)
        assert t["trade_price"] == "0.1"
        assert t["trade_volume"] == "0.20000001"

    def test_non_trade_message_is_ignored(self):
        assert parse_trade('{"status":"UP"}', recv_ts=0) is None
        assert parse_trade('{"type":"ticker","code":"KRW-BTC"}', recv_ts=0) is None

    def test_missing_field_is_ignored(self):
        assert parse_trade('{"type":"trade","code":"KRW-BTC"}', recv_ts=0) is None

    def test_invalid_json_raises(self):
        with pytest.raises(ValueError):
            parse_trade(b"not json", recv_ts=0)


class TestBackoff:
    @pytest.mark.parametrize("attempt, lo, hi", [
        (0, 0.5, 1.0),
        (1, 1.0, 2.0),
        (2, 2.0, 4.0),
        (4, 8.0, 16.0),
        (5, 15.0, 30.0),   # 32 → 상한 30
        (20, 15.0, 30.0),
    ])
    def test_bounds(self, attempt, lo, hi):
        assert backoff_delay(attempt, 1.0, 30.0, rnd=0.0) == lo
        assert backoff_delay(attempt, 1.0, 30.0, rnd=1.0) == hi

    def test_cap_10s(self):
        assert backoff_delay(10, 1.0, 10.0, rnd=1.0) == 10.0
        assert backoff_delay(10, 1.0, 10.0, rnd=0.0) == 5.0

    def test_never_immediate(self):
        # equal jitter: 최소 지연이 0이 되지 않는다
        assert all(backoff_delay(a, 1.0, 30.0) >= 0.5 for a in range(50))


class TestTickBuffer:
    @staticmethod
    def t(i: int) -> dict[str, str]:
        return {"sequential_id": str(i)}

    def test_drops_oldest_when_full(self):
        b = TickBuffer(maxlen=3)
        for i in range(5):
            b.append(self.t(i))
        assert [x["sequential_id"] for x in b.take(10)] == ["2", "3", "4"]
        assert b.dropped == 2

    def test_requeue_keeps_order(self):
        b = TickBuffer(maxlen=10)
        for i in range(5):
            b.append(self.t(i))
        batch = b.take(3)          # 0,1,2 꺼냄
        b.append(self.t(5))        # 쓰는 도중 새 체결 도착
        b.requeue(batch)           # 쓰기 실패 → 앞으로 되돌림
        assert [x["sequential_id"] for x in b.take(10)] == ["0", "1", "2", "3", "4", "5"]

    def test_requeue_overflow_drops_oldest(self):
        b = TickBuffer(maxlen=3)
        for i in range(3):
            b.append(self.t(i))
        batch = b.take(2)          # 0,1
        b.append(self.t(3))
        b.append(self.t(4))        # 버퍼: 2,3,4
        b.requeue(batch)           # 0,1,2,3,4 → 오래된 0,1 버림
        assert [x["sequential_id"] for x in b.take(10)] == ["2", "3", "4"]
        assert b.dropped == 2
