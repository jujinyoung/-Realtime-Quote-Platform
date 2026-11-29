#!/usr/bin/env bash
# 서버에서 실행: MySQL 덤프를 gzip으로 저장하고 오래된 것은 지운다.
#
#   ./deploy/backup.sh
#   crontab 예 (매일 04:00 UTC):
#   0 4 * * * cd $HOME/rqp && ./deploy/backup.sh >> $HOME/rqp-backup.log 2>&1
#
# 환경 변수: BACKUP_DIR(기본 ~/backups), KEEP_DAYS(기본 7)
set -euo pipefail

cd "$(dirname "$0")/.."
BACKUP_DIR="${BACKUP_DIR:-$HOME/backups}"
KEEP_DAYS="${KEEP_DAYS:-7}"
mkdir -p "$BACKUP_DIR"

out="$BACKUP_DIR/quotes-$(date -u '+%Y%m%dT%H%MZ').sql.gz"
# 비밀번호는 컨테이너 안의 환경 변수로 넘긴다(명령줄·프로세스 목록에 남지 않게)
docker compose exec -T mysql sh -c \
  'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysqldump -u root --single-transaction --no-tablespaces "$MYSQL_DATABASE"' \
  | gzip > "$out"

# 빈 파일이면 실패로 본다
if [[ ! -s "$out" ]]; then
  rm -f "$out"
  echo "[backup] 실패: 덤프가 비어 있습니다" >&2
  exit 1
fi

find "$BACKUP_DIR" -name 'quotes-*.sql.gz' -mtime +"$KEEP_DAYS" -delete
echo "[backup] $(date -u '+%F %T')Z $out ($(du -h "$out" | cut -f1))"
