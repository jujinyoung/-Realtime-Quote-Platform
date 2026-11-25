"""가공 워커의 정확히 한 번 반영 검증.

Redis 스트림 원본을 같은 집계 로직으로 처음부터 다시 계산해 DB의 candle_1m과 비교한다.
가공 워커가 죽었다 살아나면서 거래량을 두 번 더했다면 여기서 불일치가 나온다.
(업비트 공식 분봉과의 비교는 scripts/verify_candles.py. 그쪽은 수집 공백이 섞인다.)

실행 (저장소 루트에서):
    uv run --project backend python scripts/check_replay.py
"""

import asyncio
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))


def load_dotenv() -> None:
    env = ROOT / ".env"
    if not env.exists():
        return
    for line in env.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


load_dotenv()

from app.aggregator import MINUTE_MS, Aggregator, Trade, bucket_of  # noqa: E402
from app.config import load_settings  # noqa: E402
from app.db import create_pool  # noqa: E402
from app.processor import dt_to_ms, parse_stream_id  # noqa: E402
from app.redis_client import create_redis  # noqa: E402

FIELDS = ("open", "high", "low", "close", "volume", "trade_count")


async def main() -> int:
    cfg = load_settings()
    r = create_redis(cfg, socket_timeout=30)
    pool = await create_pool(cfg, autocommit=False)

    # 오프셋과 분봉을 같은 스냅샷에서 읽는다(그 사이 워커가 커밋해도 어긋나지 않게)
    async with pool.acquire() as conn, conn.cursor() as cur:
        await cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        await cur.execute("SELECT last_id FROM processor_offset WHERE stream_name = %s", (cfg.stream_name,))
        row = await cur.fetchone()
        if not row:
            print("processor_offset이 비어 있습니다. 가공 워커가 아직 커밋하지 않았습니다.")
            return 2
        last_id = parse_stream_id(row[0])
        await cur.execute(
            "SELECT code, bucket_start, open, high, low, close, volume, trade_count FROM candle_1m"
        )
        db = {(c, dt_to_ms(b)): dict(zip(FIELDS, rest)) for c, b, *rest in await cur.fetchall()}
        await conn.commit()

    entries = await r.xrange(cfg.stream_name, "-", "+")
    entries = [(i, f) for i, f in entries if parse_stream_id(i) <= last_id]
    if not entries:
        print("비교할 스트림 데이터가 없습니다.")
        return 2

    agg = Aggregator(late_ms=2 * MINUTE_MS)
    for _, f in entries:
        try:
            agg.add(Trade.from_fields(f))
        except (KeyError, ValueError, ArithmeticError):
            pass
    replay = {(c.code, c.bucket): c for c in agg.candles.values()}

    # 스트림은 MAXLEN으로 앞이 잘려 있을 수 있다. 종목별 첫 분은 일부만 있으므로 비교에서 뺀다.
    first_bucket: dict[str, int] = {}
    for _, f in entries:
        code = f.get("code")
        if code and code not in first_bucket:
            first_bucket[code] = bucket_of(int(f["trade_timestamp"]))

    total = mismatched = missing = 0
    problems: list[str] = []
    for (code, bucket), c in sorted(replay.items()):
        if bucket <= first_bucket.get(code, 0):
            continue
        total += 1
        d = db.get((code, bucket))
        if d is None:
            missing += 1
            problems.append(f"{code} {bucket}: DB에 없음")
            continue
        diffs = [
            f"{k} db={d[k]} replay={getattr(c, k)}"
            for k in FIELDS
            if d[k] != getattr(c, k)
        ]
        if diffs:
            mismatched += 1
            problems.append(f"{code} {bucket}: " + ", ".join(diffs))

    print(f"스트림 {len(entries)}건(last_id {'%d-%d' % last_id}까지) 재집계 → 비교한 분봉 {total}개")
    print(f"일치 {total - mismatched - missing} / 불일치 {mismatched} / DB 누락 {missing}")
    print(f"재집계 중 중복 {agg.dup_count}건, 늦은 체결 {agg.late_count}건")
    for p in problems[:20]:
        print("  " + p)

    pool.close()
    await pool.wait_closed()
    await r.aclose()
    return 0 if not problems else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
