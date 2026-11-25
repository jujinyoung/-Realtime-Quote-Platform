"""구조화(JSON) 로그. 한 줄 = 한 이벤트라서 로그 수집기가 필드 단위로 검색할 수 있다."""

import json
import logging
import sys
from datetime import UTC, datetime


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        # logger.info("...", extra={"fields": {...}})로 넘긴 구조화 필드
        fields = getattr(record, "fields", None)
        if fields:
            payload.update(fields)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        # default=str: Decimal 등 JSON 기본 타입이 아닌 값 때문에 로그 한 줄이 통째로 사라지지 않게 한다
        return json.dumps(payload, ensure_ascii=False, default=str)


def setup_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    # 라이브러리 내부 디버그 로그는 줄인다
    logging.getLogger("websockets").setLevel(logging.WARNING)
