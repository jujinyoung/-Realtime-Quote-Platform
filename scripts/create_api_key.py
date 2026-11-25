"""API 키 발급. 원문은 이때 한 번만 출력하고, DB에는 SHA-512 해시만 저장한다.

실행 (저장소 루트에서):
    backend/.venv/Scripts/python scripts/create_api_key.py --name demo-web --limit 30
또는 컨테이너 안에서:
    docker compose run --rm --no-deps -e PYTHONPATH=/srv -v ./scripts:/srv/scripts:ro \
        api python scripts/create_api_key.py --name demo-web --limit 30
"""

import argparse
import asyncio
import os
import secrets
import sys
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

from app.auth import hash_key  # noqa: E402
from app.config import load_settings  # noqa: E402
from app.db import create_pool  # noqa: E402


async def main() -> None:
    parser = argparse.ArgumentParser(description="API 키 발급")
    parser.add_argument("--name", required=True, help="고객·용도 이름 (예: demo-web)")
    parser.add_argument("--limit", type=int, default=60, help="분당 호출 한도 (기본 60)")
    args = parser.parse_args()

    raw = "rqp_" + secrets.token_urlsafe(32)  # 접두어로 어떤 서비스의 키인지 알아보게 한다
    pool = await create_pool(load_settings())
    async with pool.acquire() as conn, conn.cursor() as cur:
        await cur.execute(
            "INSERT INTO api_client (name, api_key_hash, rate_limit_per_min) VALUES (%s, %s, %s)",
            (args.name, hash_key(raw), args.limit),
        )
        client_id = cur.lastrowid
    pool.close()
    await pool.wait_closed()

    print(f"client_id={client_id} name={args.name} limit={args.limit}/min")
    print(f"API_KEY={raw}")
    print("이 키는 다시 볼 수 없습니다. 안전한 곳에 저장하세요.")


if __name__ == "__main__":
    asyncio.run(main())
