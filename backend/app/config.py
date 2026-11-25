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

    # 타임아웃 예산 (HANDOFF §7.3): 안쪽 호출이 바깥보다 짧아야 한다
    redis_timeout_s: float = 0.5
    mysql_timeout_s: float = 2.0
    request_timeout_s: float = 3.0


def load_settings() -> Settings:
    return Settings(
        redis_url=os.getenv("REDIS_URL", "redis://localhost:16379/0"),
        mysql_host=os.getenv("MYSQL_HOST", "localhost"),
        mysql_port=int(os.getenv("MYSQL_PORT", "13306")),
        mysql_user=os.getenv("MYSQL_USER", "app"),
        mysql_password=os.getenv("MYSQL_PASSWORD", ""),
        mysql_database=os.getenv("MYSQL_DATABASE", "quotes"),
    )


settings = load_settings()
