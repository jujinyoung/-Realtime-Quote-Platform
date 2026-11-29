#!/usr/bin/env bash
# 내 PC에서 실행(Git Bash·Linux·macOS): 화면을 정적 파일(web/out)로 빌드한다.
# Node를 설치하지 않아도 되도록 Docker 안의 Node로 빌드한다. Docker Desktop이 켜져 있어야 한다.
#
#   cp deploy/web.env.example deploy/web.env   # 처음 한 번, 값 채우기
#   ./deploy/build-web.sh
#
# 서버(메모리 1GB)에서 Next.js를 빌드하면 메모리가 모자라 실패하기 쉬워서 여기서 빌드한다.
set -euo pipefail

cd "$(dirname "$0")/.."
ENV_FILE=deploy/web.env
if [[ ! -f "$ENV_FILE" ]]; then
  echo "$ENV_FILE 이 없습니다. cp deploy/web.env.example $ENV_FILE 후 값을 채우세요." >&2
  exit 1
fi
# shellcheck disable=SC1090
set -a; . "$ENV_FILE"; set +a
: "${NEXT_PUBLIC_API_BASE:?web.env에 NEXT_PUBLIC_API_BASE가 필요합니다}"
: "${NEXT_PUBLIC_WS_BASE:?web.env에 NEXT_PUBLIC_WS_BASE가 필요합니다}"
: "${NEXT_PUBLIC_API_KEY:?web.env에 NEXT_PUBLIC_API_KEY가 필요합니다 (서버에서 발급한 데모 키)}"

# Git Bash가 /app 같은 경로를 Windows 경로로 바꾸지 않게 한다
export MSYS_NO_PATHCONV=1
WEB_DIR="$(pwd -W 2>/dev/null || pwd)/web"

echo "[build-web] $NEXT_PUBLIC_API_BASE 용으로 빌드"
docker run --rm \
  -v "$WEB_DIR:/app" \
  -v rqp-web-node-modules:/app/node_modules \
  -w /app \
  -e NEXT_OUTPUT=export \
  -e NEXT_TELEMETRY_DISABLED=1 \
  -e NEXT_PUBLIC_API_BASE \
  -e NEXT_PUBLIC_WS_BASE \
  -e NEXT_PUBLIC_API_KEY \
  node:22-alpine \
  sh -c "npm ci --no-audit --no-fund && npm run build"

test -f web/out/index.html
echo "[build-web] 완료: web/out ($(du -sh web/out | cut -f1))"
