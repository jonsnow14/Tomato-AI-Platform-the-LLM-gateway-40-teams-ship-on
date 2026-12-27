#!/usr/bin/env bash
# Back up Postgres and Redis from the running Compose stack.
set -euo pipefail
umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
DEST="${TOMATO_BACKUP_DIR:-$ROOT/backups}"
KEEP="${TOMATO_BACKUP_KEEP:-7}"
KEY="${TOMATO_BACKUP_KEY_FILE:-}"
BUCKET="${TOMATO_BACKUP_BUCKET:-}"

case "$KEEP" in
  ''|*[!0-9]*|0) echo "TOMATO_BACKUP_KEEP must be a positive integer" >&2; exit 1 ;;
esac
if [ -n "$BUCKET" ] && [ -z "$KEY" ]; then
  echo "TOMATO_BACKUP_KEY_FILE is required for off-host backups" >&2
  exit 1
fi
if [ -n "$KEY" ] && [ ! -r "$KEY" ]; then
  echo "Backup encryption key is not readable" >&2
  exit 1
fi

mkdir -p "$DEST"
chmod 700 "$DEST"
exec 9>"$DEST/.lock"
flock -n 9 || { echo "Another backup is running" >&2; exit 1; }

WORK="$(mktemp -d "$DEST/.partial-XXXXXX")"
trap 'rm -rf -- "$WORK"' EXIT
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
NAME="tomato-$STAMP-$$"

docker compose exec -T postgres sh -c \
  'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc' > "$WORK/postgres.dump"
docker compose exec -T redis redis-cli --rdb /tmp/tomato-backup.rdb
docker compose exec -T redis cat /tmp/tomato-backup.rdb > "$WORK/redis.rdb"
docker compose exec -T redis rm -f /tmp/tomato-backup.rdb

test -s "$WORK/postgres.dump"
test -s "$WORK/redis.rdb"
tar -C "$WORK" -cf "$WORK/$NAME.tar" postgres.dump redis.rdb

if [ -n "$KEY" ]; then
  FILE="$NAME.tar.enc"
  openssl enc -aes-256-cbc -pbkdf2 -iter 200000 -salt \
    -in "$WORK/$NAME.tar" -out "$WORK/$FILE" -pass "file:$KEY"
else
  FILE="$NAME.tar"
fi
mv "$WORK/$FILE" "$DEST/$FILE"

if [ -n "$BUCKET" ]; then
  oci os object put --auth instance_principal --bucket-name "$BUCKET" \
    --name "$FILE" --file "$DEST/$FILE" --force
fi

# Delete only completed backups created by this script.
mapfile -t OLD < <(find "$DEST" -maxdepth 1 -type f \
  '(' -name 'tomato-*.tar' -o -name 'tomato-*.tar.enc' ')' -printf '%T@ %p\n' \
  | sort -nr | tail -n +"$((KEEP + 1))" | cut -d' ' -f2-)
for old in "${OLD[@]}"; do
  rm -f -- "$old"
done
echo "Created $DEST/$FILE"
