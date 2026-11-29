#!/usr/bin/env bash
# 내 PC에서 실행: 빌드한 화면(web/out)을 GCP VM으로 올린다. gcloud CLI 로그인이 되어 있어야 한다.
#
#   ./deploy/upload-web.sh
#
# deploy/web.env의 GCP_VM, GCP_ZONE, REMOTE_DIR을 쓴다. Linux·macOS·Git Bash(Windows)에서 동작.
set -euo pipefail

cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
set -a; . deploy/web.env; set +a
: "${GCP_VM:?web.env에 GCP_VM(인스턴스 이름)이 필요합니다}"
: "${GCP_ZONE:?web.env에 GCP_ZONE이 필요합니다 (예: us-west1-b)}"
REMOTE_DIR="${REMOTE_DIR:-rqp}"
# VM에서 저장소를 내려받은 계정. 비우면 gcloud가 내 PC 사용자 이름으로 접속한다
TARGET="${REMOTE_USER:+$REMOTE_USER@}$GCP_VM"

test -f web/out/index.html || { echo "web/out이 없습니다. 먼저 ./deploy/build-web.sh" >&2; exit 1; }

# Windows의 Git Bash에서 gcloud(bash 스크립트)는 PATH의 python을 찾는데, 그게 Microsoft Store
# 바로가기면 «Python was not found»로 멈춘다. gcloud 설치에 들어 있는 Python을 쓰게 한다.
if [[ -z "${CLOUDSDK_PYTHON:-}" ]] && command -v gcloud >/dev/null 2>&1; then
  bundled="$(dirname "$(command -v gcloud)")/../platform/bundledpython/python.exe"
  [[ -f "$bundled" ]] && export CLOUDSDK_PYTHON="$bundled"
fi
command -v gcloud >/dev/null 2>&1 || { echo "gcloud를 찾을 수 없습니다. Google Cloud CLI를 설치하고 Git Bash를 새로 여세요." >&2; exit 1; }

# Windows에서는 gcloud(Windows 프로그램)가 읽을 수 있게 압축 파일 경로를 C:/... 형태로 넘긴다.
# 원격 경로는 슬래시 없는 홈 상대경로(web-out.tgz)로 써서 Git Bash의 자동 경로 변환에 걸리지 않게 한다.
tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT
archive="$tmpdir/web-out.tgz"
tar -czf "$archive" -C web out
local_path="$archive"
command -v cygpath >/dev/null 2>&1 && local_path="$(cygpath -m "$archive")"

echo "[upload-web] $TARGET:~/$REMOTE_DIR/web/out 으로 전송"
gcloud compute scp "$local_path" "$TARGET:web-out.tgz" --zone "$GCP_ZONE"
gcloud compute ssh "$TARGET" --zone "$GCP_ZONE" --command \
  "set -e; cd ~/$REMOTE_DIR/web; rm -rf out.new; mkdir out.new; \
   tar -xzf ~/web-out.tgz -C out.new --strip-components=1; \
   rm -rf out.old; if [ -d out ]; then mv out out.old; fi; mv out.new out; rm -f ~/web-out.tgz; \
   cd ~/$REMOTE_DIR && docker compose restart caddy >/dev/null 2>&1 || true"
echo "[upload-web] 완료"
