#!/usr/bin/env bash
# 장애 재현 (HANDOFF §8). 저장소 루트에서 실행한다. Linux·macOS·Git Bash(Windows)에서 동작.
#
#   ./scripts/chaos.sh a      # 수집기 네트워크 단절 (기본 90초)
#   ./scripts/chaos.sh b      # 가공 워커 강제 종료 후 3분 뒤 재시작 + 스트림 재집계 대조
#   ./scripts/chaos.sh all
#
# 환경 변수: OUTAGE_S(A 단절 시간, 기본 90), PAUSE_S(B 정지 시간, 기본 180), API(기본 http://127.0.0.1:8000)
set -euo pipefail

cd "$(dirname "$0")/.."
# Windows(Git Bash) 파이프에서 파이썬이 한글을 CP949로 내보내 깨지는 것을 막는다
export PYTHONIOENCODING=utf-8
API="${API:-http://127.0.0.1:8000}"
OUTAGE_S="${OUTAGE_S:-90}"
PAUSE_S="${PAUSE_S:-180}"

ts() { date '+%H:%M:%S'; }

# 스크립트가 중간에 죽어도(Ctrl+C 포함) 끊어 둔 네트워크와 멈춘 워커를 원래대로 돌려놓는다
RESTORE_NETWORK=""
RESTORE_CONTAINER=""
cleanup() {
  if [[ -n "$RESTORE_NETWORK" ]]; then
    docker network connect "$RESTORE_NETWORK" "$RESTORE_CONTAINER" >/dev/null 2>&1 || true
  fi
  docker compose start processor >/dev/null 2>&1 || true
}
trap cleanup EXIT
log() { echo "[$(ts)] $*"; }

# /health에서 상태와 사유만 뽑는다 (jq 없이)
health_line() {
  local body status reasons
  body="$(curl -s --max-time 3 "$API/health" || true)"
  status="$(printf '%s' "$body" | sed -n 's/.*"status": *"\([A-Z]*\)".*/\1/p')"
  reasons="$(printf '%s' "$body" | sed -n 's/.*"reasons": *\[\([^]]*\)\].*/\1/p' | tr -d '"')"
  echo "${status:-UNREACHABLE} ${reasons}"
}

# 상태가 바뀔 때만 기록하면서 지정한 초만큼 감시한다.
# 사유의 경과 초(no_ticks_for_12s)는 계속 바뀌므로 숫자를 지운 값으로 비교한다.
watch_health() {
  local seconds="$1" prev="" cur key end
  end=$((SECONDS + seconds))
  while (( SECONDS < end )); do
    cur="$(health_line)"
    key="$(printf '%s' "$cur" | sed -E 's/[0-9]+s/Ns/g')"
    if [[ "$key" != "$prev" ]]; then
      log "health: $cur"
      prev="$key"
    fi
    sleep 2
  done
}

python_bin() {
  for p in backend/.venv/Scripts/python.exe backend/.venv/bin/python; do
    [[ -x "$p" ]] && { echo "$p"; return; }
  done
  echo ""
}

scenario_a() {
  local container since network
  container="$(docker compose ps -q collector)"
  # 프로젝트 이름에 기대지 않고 컨테이너가 실제로 붙어 있는 네트워크를 읽는다
  network="$(docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$container")"
  since="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  log "=== A. 수집기 네트워크 단절 ${OUTAGE_S}초 ==="
  log "health: $(health_line)"
  docker network disconnect "$network" "$container"
  RESTORE_NETWORK="$network"; RESTORE_CONTAINER="$container"
  log "네트워크 끊음 (collector는 업비트·Redis 모두에 닿지 못한다)"
  watch_health "$OUTAGE_S"
  docker network connect "$network" "$container"
  RESTORE_NETWORK=""
  log "네트워크 다시 연결"
  watch_health 30
  log "--- collector 로그 (재연결 관련)"
  docker compose logs collector --since "$since" --no-log-prefix \
    | grep -E 'reconnect_backoff|"connected"|redis_write' \
    | sed -E 's/.*"ts": "[^T]*T([0-9:.]*)[^"]*".*"msg": "([a-z_]*)"(.*)\}$/\1 \2\3/' || true
  log "--- 기록된 끊긴 구간 (feed:gaps 최신)"
  docker compose exec -T redis redis-cli LINDEX feed:gaps 0
}

scenario_b() {
  local py
  log "=== B. 가공 워커 강제 종료(SIGKILL) → ${PAUSE_S}초 뒤 재시작 ==="
  log "pending(종료 직전): $(docker compose exec -T redis redis-cli XPENDING ticks processor | head -1)"
  docker compose kill processor >/dev/null 2>&1
  log "processor SIGKILL"
  watch_health "$PAUSE_S"
  log "미배달(lag): $(docker compose exec -T redis redis-cli XINFO GROUPS ticks | tr '\n' ' ' | sed -n 's/.*lag \([0-9]*\).*/\1/p')건"
  docker compose start processor >/dev/null 2>&1
  log "processor 재시작"
  sleep 15
  docker compose logs processor --since 20s --no-log-prefix \
    | grep -E 'processor_start|pending_replayed' \
    | sed -E 's/.*"msg": "([a-z_]*)"(.*)\}$/\1\2/' || true
  log "health: $(health_line)"
  log "--- 스트림 원본 재집계와 DB 분봉 대조"
  py="$(python_bin)"
  if [[ -n "$py" ]]; then
    "$py" scripts/check_replay.py
  else
    # 호스트에 Python 환경이 없으면 컨테이너 안에서 돌린다
    MSYS_NO_PATHCONV=1 docker compose run --rm --no-deps -e PYTHONPATH=/srv \
      -v "$(pwd -W 2>/dev/null || pwd)/scripts:/srv/scripts:ro" processor python scripts/check_replay.py
  fi
}

case "${1:-all}" in
  a) scenario_a ;;
  b) scenario_b ;;
  all) scenario_a; echo; scenario_b ;;
  *) echo "usage: $0 a|b|all" >&2; exit 2 ;;
esac
