"""/health 상태 판정 (HANDOFF §7.3). 판정은 순수 함수라 테스트로 고정한다.

- 전 종목 중 «가장 최근» 체결을 기준으로 판정한다. 종목별로 판정하면 새벽에 거래가 뜸한
  종목 하나 때문에 전체가 DEGRADED로 오탐이 난다. 종목별 경과 시간은 참고 정보로만 낸다.
- OK:       수집기 연결됨, 마지막 체결 후 10초 이내, 가공 워커 정상
- DEGRADED: 수집기 재연결 중·정보 없음, 마지막 체결 후 10초 초과, 가공 워커 커밋 실패·정보 없음
- DOWN:     마지막 체결 후 60초 초과, 또는 Redis·MySQL 응답 없음
"""

from __future__ import annotations

from dataclasses import dataclass, field

DEGRADED_AFTER_S = 10
DOWN_AFTER_S = 60


@dataclass
class HealthInput:
    now_ms: int
    redis_ok: bool
    mysql_ok: bool
    collector: dict[str, str] | None   # health:collector 해시. None이면 수집기 정보 없음(죽었거나 TTL 만료)
    processor: dict[str, str] | None   # health:processor 해시
    last_ticks: dict[str, int | None] = field(default_factory=dict)  # 종목 → 마지막 trade_timestamp


def tick_ages(inp: HealthInput) -> dict[str, float | None]:
    return {
        code: None if ts is None else round((inp.now_ms - ts) / 1000, 1)
        for code, ts in inp.last_ticks.items()
    }


def evaluate(inp: HealthInput) -> tuple[str, list[str]]:
    """(상태, 이유 목록)."""
    down: list[str] = []
    degraded: list[str] = []

    if not inp.redis_ok:
        down.append("redis_unreachable")
    if not inp.mysql_ok:
        down.append("mysql_unreachable")

    ages = [a for a in tick_ages(inp).values() if a is not None]
    freshest = min(ages) if ages else None
    if freshest is None:
        down.append("no_ticks")
    elif freshest > DOWN_AFTER_S:
        down.append(f"no_ticks_for_{int(freshest)}s")
    elif freshest > DEGRADED_AFTER_S:
        degraded.append(f"no_ticks_for_{int(freshest)}s")

    if inp.collector is None:
        degraded.append("collector_missing")
    elif inp.collector.get("connected") != "1":
        degraded.append("collector_reconnecting")

    if inp.processor is None:
        degraded.append("processor_missing")
    elif inp.processor.get("commit_failing") == "1":
        degraded.append("processor_commit_failing")

    if down:
        return "DOWN", down + degraded
    if degraded:
        return "DEGRADED", degraded
    return "OK", []
