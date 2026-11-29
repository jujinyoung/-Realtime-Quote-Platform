"""환경 변수에서 설정을 읽는다. 값은 docker-compose.yml과 .env에서 들어온다."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    redis_url: str
    mysql_host: str
    mysql_port: int
    mysql_user: str
    mysql_password: str
    mysql_database: str

    codes: tuple[str, ...] = ("KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE")
    log_level: str = "INFO"

    # 타임아웃 예산 (HANDOFF §7.3): 안쪽 호출이 바깥보다 짧아야 한다
    redis_timeout_s: float = 0.5
    mysql_timeout_s: float = 2.0
    request_timeout_s: float = 3.0

    # 수집기 (HANDOFF §6)
    upbit_ws_url: str = "wss://api.upbit.com/websocket/v1"
    ws_ping_interval_s: float = 20.0
    ws_ping_timeout_s: float = 10.0
    ws_idle_timeout_s: float = 30.0      # 이 시간 동안 메시지가 없으면 직접 끊고 재연결
    backoff_base_s: float = 1.0
    # 30초로 두면 네트워크가 돌아온 뒤에도 재연결이 최대 30초 늦는다(작업 1 단절 실험에서 27초).
    # 클라이언트가 하나라 업비트 연결 요청 제한에 여유가 있으므로 10초로 둔다.
    backoff_max_s: float = 10.0
    backoff_reset_after_s: float = 60.0  # 이만큼 안정적으로 연결되면 백오프를 처음으로 되돌린다
    buffer_max: int = 10_000             # Redis 장애 동안 메모리에 담아 둘 최대 체결 수
    stream_name: str = "ticks"
    stream_maxlen: int = 100_000


def load_settings() -> Settings:
    codes = os.getenv("MARKET_CODES")
    return Settings(
        codes=tuple(c.strip() for c in codes.split(",") if c.strip()) if codes else Settings.codes,
        log_level=os.getenv("LOG_LEVEL", "INFO"),
        # 호스트에서 실행할 때의 기본값. Windows에서 localhost는 IPv6(::1)로 먼저 풀리는데
        # 컨테이너 포트는 127.0.0.1에만 열려 있어서 연결이 타임아웃 난다
        redis_url=os.getenv("REDIS_URL", "redis://127.0.0.1:16379/0"),
        mysql_host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        mysql_port=int(os.getenv("MYSQL_PORT", "13306")),
        mysql_user=os.getenv("MYSQL_USER", "app"),
        mysql_password=os.getenv("MYSQL_PASSWORD", ""),
        mysql_database=os.getenv("MYSQL_DATABASE", "quotes"),
        # 메모리가 작은 서버(1GB)에서는 스트림 길이를 줄인다. 가공 워커가 이만큼 밀리기 전에는 잘리지 않는다
        stream_maxlen=int(os.getenv("STREAM_MAXLEN", str(Settings.stream_maxlen))),
    )


settings = load_settings()
