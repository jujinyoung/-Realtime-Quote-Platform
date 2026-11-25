"""정합성 검증: 우리 candle_1m을 업비트 공식 1분봉과 비교한다 (HANDOFF §8).

- 기간: 최근 N분(기본 30). 진행 중인 마지막 2분은 뺀다(아직 확정되지 않은 분봉).
- OHLC는 정확히 같아야 하고, 거래량은 1e-8 이내 차이를 같다고 본다.
- 일치율은 두 가지로 낸다: 전체 / 수집 공백 구간(feed:gaps) 제외.
- 불일치는 원인별로 분류한다: 공백 구간 / 우리 쪽에 없음 / 업비트 쪽에 없음 / 값 차이(필드별).

실행 (저장소 루트에서):
    backend/.venv/Scripts/python scripts/verify_candles.py [--minutes 30] [--markdown]
"""

import argparse
import asyncio
import json
import os
import sys
import time
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

env = ROOT / ".env"
if env.exists():
    for line in env.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())

import httpx  # noqa: E402

from app.config import load_settings  # noqa: E402
from app.db import create_pool  # noqa: E402
from app.processor import dt_to_ms, ms_to_dt  # noqa: E402
from app.redis_client import create_redis  # noqa: E402

UPBIT = "https://api.upbit.com/v1/candles/minutes/1"
MINUTE_MS = 60_000
VOLUME_TOL = Decimal("0.00000001")
FIELDS = ("open", "high", "low", "close")
UPBIT_FIELDS = {"open": "opening_price", "high": "high_price", "low": "low_price", "close": "trade_price"}


async def fetch_upbit(client: httpx.AsyncClient, code: str, count: int) -> dict[int, dict]:
    r = await client.get(UPBIT, params={"market": code, "count": count})
    r.raise_for_status()
    rows = json.loads(r.text, parse_float=Decimal)
    out = {}
    for row in rows:
        bucket = dt_to_ms(datetime.fromisoformat(row["candle_date_time_utc"]))
        out[bucket] = {
            **{k: Decimal(str(row[v])) for k, v in UPBIT_FIELDS.items()},
            "volume": Decimal(str(row["candle_acc_trade_volume"])),
        }
    return out


def in_gap(bucket: int, gaps: list[tuple[int, int]]) -> bool:
    return any(g0 < bucket + MINUTE_MS and bucket <= g1 for g0, g1 in gaps)


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=30)
    parser.add_argument("--markdown", action="store_true", help="README에 붙일 표로 출력")
    args = parser.parse_args()

    cfg = load_settings()
    now_ms = int(time.time() * 1000)
    end = now_ms - now_ms % MINUTE_MS - 2 * MINUTE_MS     # 진행 중인 2분 제외 (이 시각 미만)
    start = end - args.minutes * MINUTE_MS

    pool = await create_pool(cfg)
    async with pool.acquire() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT code, bucket_start, open, high, low, close, volume FROM candle_1m"
            " WHERE bucket_start >= %s AND bucket_start < %s",
            (ms_to_dt(start), ms_to_dt(end)),
        )
        ours: dict[str, dict[int, dict]] = {c: {} for c in cfg.codes}
        for code, b, o, h, lo, c, v in await cur.fetchall():
            if code in ours:
                ours[code][dt_to_ms(b)] = {"open": o, "high": h, "low": lo, "close": c, "volume": v}
    pool.close()
    await pool.wait_closed()

    r = create_redis(cfg, socket_timeout=5)
    gaps = []
    for raw in await r.lrange("feed:gaps", 0, -1):
        g = json.loads(raw)
        gaps.append((g["from_ms"], g["to_ms"]))
    await r.aclose()

    # 업비트는 체결이 없는 분을 응답에서 뺀다. 기간을 덮도록 넉넉히 받는다(최대 200).
    count = min(200, args.minutes + 10)
    async with httpx.AsyncClient(timeout=10, headers={"User-Agent": "rqp-verify/0.1"}) as client:
        upbit = {}
        for code in cfg.codes:
            upbit[code] = await fetch_upbit(client, code, count)
            await asyncio.sleep(0.15)  # 업비트 요청 수 제한 여유

    summary = []
    details: list[str] = []
    causes = Counter()
    for code in cfg.codes:
        theirs = {b: v for b, v in upbit[code].items() if start <= b < end}
        mine = ours[code]
        buckets = sorted(set(theirs) | set(mine))
        total = matched = total_ng = matched_ng = 0
        for b in buckets:
            gap = in_gap(b, gaps)
            t, m = theirs.get(b), mine.get(b)
            if t is None:
                cause = "업비트에 없음"
            elif m is None:
                cause = "우리 쪽에 없음"
            else:
                diff = [k for k in FIELDS if t[k] != m[k]]
                if abs(t["volume"] - m["volume"]) > VOLUME_TOL:
                    diff.append("volume")
                cause = ("값 차이: " + ",".join(diff)) if diff else None

            total += 1
            matched += cause is None
            if not gap:
                total_ng += 1
                matched_ng += cause is None
            if cause:
                label = f"공백 구간({cause})" if gap else cause
                causes[label] += 1
                kst = datetime.fromtimestamp(b / 1000, UTC).astimezone().strftime("%H:%M")
                extra = ""
                if t and m:
                    extra = " | " + ", ".join(
                        f"{k} 업비트={t[k]} 우리={m[k]}"
                        for k in (*FIELDS, "volume")
                        if (t[k] != m[k] if k != "volume" else abs(t[k] - m[k]) > VOLUME_TOL)
                    )
                details.append(f"{code} {kst} {label}{extra}")
        summary.append((code, total, matched, total_ng, matched_ng))

    def rate(a: int, b: int) -> str:
        return f"{a / b * 100:.1f}% ({a}/{b})" if b else "-"

    span = (
        f"{datetime.fromtimestamp(start / 1000).strftime('%Y-%m-%d %H:%M')}"
        f" ~ {datetime.fromtimestamp(end / 1000).strftime('%H:%M')} (로컬 시각, {args.minutes}분)"
    )
    if args.markdown:
        print(f"기간: {span}\n")
        print("| 종목 | 전체 일치율 | 수집 공백 제외 일치율 |")
        print("|---|---|---|")
        for code, t, m, tn, mn in summary:
            print(f"| {code} | {rate(m, t)} | {rate(mn, tn)} |")
        t_all = sum(s[1] for s in summary)
        m_all = sum(s[2] for s in summary)
        tn_all = sum(s[3] for s in summary)
        mn_all = sum(s[4] for s in summary)
        print(f"| **합계** | **{rate(m_all, t_all)}** | **{rate(mn_all, tn_all)}** |")
        if causes:
            print("\n| 불일치 원인 | 분봉 수 |\n|---|---|")
            for k, v in causes.most_common():
                print(f"| {k} | {v} |")
    else:
        print(f"기간: {span}")
        for code, t, m, tn, mn in summary:
            print(f"{code:9} 전체 {rate(m, t):>16}   공백 제외 {rate(mn, tn):>16}")
        print("불일치 원인:", dict(causes) or "없음")
    if details:
        print("\n불일치 분봉:")
        for d in details[:40]:
            print("  " + d)
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
