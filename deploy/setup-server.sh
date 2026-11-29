#!/usr/bin/env bash
# 새 Ubuntu·Debian 서버(GCP e2-micro 등) 초기 설정. 한 번만 실행한다.
#
#   bash deploy/setup-server.sh
#
# 하는 일: 스왑 2GB, Docker Engine + Compose 플러그인 설치(Docker 공식 apt 저장소),
#          Docker 로그 크기 제한, 현재 사용자를 docker 그룹에 추가
set -euo pipefail

log() { echo "[setup] $*"; }

# 1) 스왑: 메모리 1GB로는 이미지 빌드 중 메모리가 모자랄 수 있다
# swapon은 Debian에서 일반 사용자 PATH(/usr/sbin 제외)에 없어서 /proc/swaps로 확인한다
if ! grep -q '^/swapfile ' /proc/swaps; then
  log "스왑 2GB 생성"
  sudo fallocate -l 2G /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile >/dev/null
  sudo swapon /swapfile
  grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
  # 메모리가 정말 모자랄 때만 스왑을 쓰게 한다
  echo 'vm.swappiness=10' | sudo tee /etc/sysctl.d/99-swappiness.conf >/dev/null
  sudo sysctl -q -p /etc/sysctl.d/99-swappiness.conf
else
  log "스왑이 이미 있음"
fi

# 2) Docker Engine (공식 apt 저장소)
if ! command -v docker >/dev/null 2>&1; then
  log "Docker 설치"
  # Ubuntu와 Debian(GCP 기본 이미지) 모두 지원. 저장소 주소가 배포판별로 다르다
  . /etc/os-release
  case "$ID" in
    ubuntu|debian) DISTRO="$ID" ;;
    *) echo "지원하지 않는 OS: $ID (Ubuntu 또는 Debian이 필요합니다)" >&2; exit 1 ;;
  esac
  sudo apt-get update -q
  sudo apt-get install -y -q ca-certificates curl
  sudo install -m 0755 -d /etc/apt/keyrings
  sudo curl -fsSL "https://download.docker.com/linux/${DISTRO}/gpg" -o /etc/apt/keyrings/docker.asc
  sudo chmod a+r /etc/apt/keyrings/docker.asc
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/${DISTRO} ${VERSION_CODENAME} stable" \
    | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update -q
  sudo apt-get install -y -q docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
else
  log "Docker가 이미 설치됨: $(docker --version)"
fi

# 3) 로그 크기 제한 (compose 밖에서 띄운 컨테이너까지 적용)
if [[ ! -f /etc/docker/daemon.json ]]; then
  log "Docker 로그 크기 제한"
  echo '{"log-driver":"json-file","log-opts":{"max-size":"10m","max-file":"3"}}' | sudo tee /etc/docker/daemon.json >/dev/null
  sudo systemctl restart docker
fi

sudo systemctl enable --now docker >/dev/null

# 4) sudo 없이 docker 사용
if ! id -nG "$USER" | grep -qw docker; then
  sudo usermod -aG docker "$USER"
  log "docker 그룹에 추가했습니다. SSH를 끊고 다시 접속해야 적용됩니다."
fi

log "완료. 메모리: $(free -h | awk '/Mem:/{print $2}'), 스왑: $(free -h | awk '/Swap:/{print $2}')"
