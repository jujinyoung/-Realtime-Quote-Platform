import redis.asyncio as redis

from app.config import Settings


def create_redis(settings: Settings, socket_timeout: float | None = None) -> redis.Redis:
    """socket_timeout 기본값은 API 타임아웃 예산(0.5초).
    BLOCK으로 기다리는 소비자(가공 워커)는 대기 시간보다 긴 값을 넘겨야 한다."""
    return redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_timeout=socket_timeout or settings.redis_timeout_s,
        socket_connect_timeout=settings.redis_timeout_s,
    )
