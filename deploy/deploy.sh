#!/usr/bin/env bash
# 서버에서 실행: 최신 코드를 받아 백엔드를 다시 빌드·실행하고 상태를 확인한다.
#
#   ./deploy/deploy.sh            # 현재 브랜치 최신으로
#
# 화면(web/out)은 서버에서 빌드하지 않는다. 내 PC에서 deploy/build-web.sh → deploy/upload-web.sh.
set -euo pipefail

cd "$(dirname "$0")/.."
log() { echo "[deploy $(date '+%H:%M:%S')] $*"; }

if [[ ! -f .env ]]; then
  echo ".env가 없습니다. cp .env.example .env 후 운영 값을 채우세요." >&2
  exit 1
fi
if ! grep -q '^COMPOSE_FILE=.*docker-compose.prod.yml' .env; then
  echo ".env에 COMPOSE_FILE=docker-compose.yml:docker-compose.prod.yml 이 있어야 합니다." >&2
  exit 1
fi
if [[ ! -f web/out/index.html ]]; then
  log "경고: web/out/index.html이 없습니다. 화면을 아직 올리지 않았다면 내 PC에서 deploy/upload-web.sh를 실행하세요."
  mkdir -p web/out
fi

log "코드 받기"
git pull --ff-only

# collector·processor·api는 같은 Dockerfile이다. 한꺼번에 빌드하면 작은 서버(1GB, 느린 디스크)에서
# 같은 작업을 세 번 동시에 해서 «exporting to image»에서 한참 멈춘다. api를 먼저 빌드하고
# 나머지는 캐시를 그대로 쓰게 한다.
log "백엔드 이미지 빌드 (처음에는 몇 분 걸립니다)"
docker compose build api
docker compose build collector
docker compose build processor

log "실행"
docker compose up -d --remove-orphans
docker image prune -f >/dev/null

log "상태 확인"
for i in $(seq 1 30); do
  if body=$(curl -fsS http://127.0.0.1:8000/health 2>/dev/null); then
    echo "$body"
    log "완료"
    exit 0
  fi
  sleep 2
done
docker compose ps
log "API가 60초 안에 응답하지 않았습니다. docker compose logs api processor collector 로 확인하세요."
exit 1
