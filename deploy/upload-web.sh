#!/usr/bin/env bash
# 내 PC에서 실행: 빌드한 화면(web/out)을 GCP VM으로 올린다. gcloud CLI 로그인이 되어 있어야 한다.
#
#   ./deploy/upload-web.sh
#
# deploy/web.env의 GCP_VM, GCP_ZONE, REMOTE_DIR을 쓴다.
set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
set -a; . deploy/web.env; set +a
: "${GCP_VM:?web.env에 GCP_VM(인스턴스 이름)이 필요합니다}"
: "${GCP_ZONE:?web.env에 GCP_ZONE이 필요합니다 (예: us-west1-b)}"
REMOTE_DIR="${REMOTE_DIR:-rqp}"

test -f web/out/index.html || { echo "web/out이 없습니다. 먼저 ./deploy/build-web.sh" >&2; exit 1; }

archive="$(mktemp -d)/web-out.tgz"
tar -czf "$archive" -C web out

# Git Bash에서 경로 변환이 끼지 않게 한다
export MSYS_NO_PATHCONV=1

# Windows의 Git Bash에서 gcloud(bash 스크립트)는 PATH의 python을 찾는데, 그게 Microsoft Store
# 바로가기면 «Python was not found»로 멈춘다. gcloud 설치에 들어 있는 Python을 쓰게 한다.
if [[ -z "${CLOUDSDK_PYTHON:-}" ]] && command -v gcloud >/dev/null 2>&1; then
  bundled="$(dirname "$(command -v gcloud)")/../platform/bundledpython/python.exe"
  [[ -f "$bundled" ]] && export CLOUDSDK_PYTHON="$bundled"
fi
command -v gcloud >/dev/null 2>&1 || { echo "gcloud를 찾을 수 없습니다. Google Cloud CLI를 설치하고 Git Bash를 새로 여세요." >&2; exit 1; }
echo "[upload-web] $GCP_VM:$REMOTE_DIR/web/out 으로 전송"
gcloud compute scp "$archive" "$GCP_VM:/tmp/web-out.tgz" --zone "$GCP_ZONE"
gcloud compute ssh "$GCP_VM" --zone "$GCP_ZONE" --command \
  "set -e; mkdir -p ~/$REMOTE_DIR/web; rm -rf ~/$REMOTE_DIR/web/out.new; mkdir ~/$REMOTE_DIR/web/out.new; \
   tar -xzf /tmp/web-out.tgz -C ~/$REMOTE_DIR/web/out.new --strip-components=1; \
   rm -rf ~/$REMOTE_DIR/web/out.old; [ -d ~/$REMOTE_DIR/web/out ] && mv ~/$REMOTE_DIR/web/out ~/$REMOTE_DIR/web/out.old || true; \
   mv ~/$REMOTE_DIR/web/out.new ~/$REMOTE_DIR/web/out; rm -f /tmp/web-out.tgz; \
   cd ~/$REMOTE_DIR && docker compose restart caddy >/dev/null 2>&1 || true"
rm -f "$archive"
echo "[upload-web] 완료"
