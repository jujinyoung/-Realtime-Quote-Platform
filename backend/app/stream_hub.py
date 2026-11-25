"""실시간 배포 허브 (HANDOFF §7.3).

- Redis `quotes`·`candles` 채널은 API 프로세스당 구독 하나만 연다. 클라이언트마다 SUBSCRIBE하지 않는다.
- 클라이언트마다 «종목별 최신값만 남기는 버퍼»(conflation)를 둔다.
  느린 클라이언트는 중간 시세를 건너뛰고 항상 최신값을 받는다. 큐에 쌓아 두다 오래된 것을 버리는
  방식과 달리, 버퍼 크기가 «구독 종목 수 × 메시지 종류»로 고정되고 받는 값이 늘 최신이다.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import defaultdict

import redis.asyncio as redis

log = logging.getLogger("api.hub")

CHANNELS = {"quotes": "quote", "candles": "candle"}


class Subscriber:
    def __init__(self, codes: set[str]) -> None:
        self.codes = codes
        self._pending: dict[tuple[str, str], str] = {}
        self._event = asyncio.Event()
        self.conflated = 0
        self.sent = 0

    def offer(self, kind: str, code: str, message: str) -> None:
        if code not in self.codes:
            return
        key = (kind, code)
        if key in self._pending:
            self.conflated += 1  # 아직 못 보낸 값을 더 새로운 값으로 덮어쓴다
        self._pending[key] = message
        self._event.set()

    async def next_batch(self) -> list[str]:
        await self._event.wait()
        self._event.clear()
        batch = list(self._pending.values())
        self._pending.clear()
        return batch


class Hub:
    def __init__(self, r: redis.Redis) -> None:
        self.redis = r
        self.subscribers: set[Subscriber] = set()
        self.connections: dict[int, int] = defaultdict(int)  # client_id → 동시 연결 수
        self.connected = False
        self.dropped_clients = 0
        self._conflated_closed = 0  # 연결이 끝난 구독자들의 누적값

    @property
    def conflated_count(self) -> int:
        return self._conflated_closed + sum(s.conflated for s in self.subscribers)

    def register(self, client_id: int, sub: Subscriber) -> None:
        self.subscribers.add(sub)
        self.connections[client_id] += 1

    def unregister(self, client_id: int, sub: Subscriber) -> None:
        if sub in self.subscribers:
            self.subscribers.discard(sub)
            self._conflated_closed += sub.conflated
            self.connections[client_id] -= 1
            if self.connections[client_id] <= 0:
                del self.connections[client_id]

    def dispatch(self, channel: str, data: str) -> None:
        kind = CHANNELS.get(channel)
        if kind is None:
            return
        try:
            payload = json.loads(data)
        except ValueError:
            return
        code = payload.get("code")
        if not code:
            return
        message = json.dumps({"type": kind, **payload})
        for sub in self.subscribers:
            sub.offer(kind, code, message)

    async def run(self) -> None:
        delay = 1.0
        while True:
            pubsub = self.redis.pubsub(ignore_subscribe_messages=True)
            try:
                await pubsub.subscribe(*CHANNELS)
                self.connected = True
                delay = 1.0
                log.info("hub_subscribed", extra={"fields": {"channels": list(CHANNELS)}})
                while True:
                    msg = await pubsub.get_message(timeout=1.0)
                    if msg and msg.get("type") == "message":
                        self.dispatch(msg["channel"], msg["data"])
            except asyncio.CancelledError:
                raise
            except (redis.RedisError, OSError) as e:
                self.connected = False
                log.warning("hub_disconnected", extra={"fields": {"error": str(e), "retry_s": delay}})
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10.0)
            finally:
                try:
                    await pubsub.aclose()
                except Exception:
                    pass
