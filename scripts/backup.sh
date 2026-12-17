#!/usr/bin/env bash
# پشتیبان‌گیری کامل — دیتابیس (فرمت سفارشی pg_dump) + فایل‌های storage
# دور ۱۲ (فوق‌سنگین): DR آماده است؛ RUNBOOK بخش «بازیابی فاجعه» را ببینید.
#
# استفاده:  ./scripts/backup.sh [پوشهٔ مقصد]
#   مقصد پیش‌فرض: ./backups
#   DSN از SHM_DATABASE__URL خوانده می‌شود (متغیر محیط یا .env).
#   نگهداری: RETENTION_DAYS (پیش‌فرض ۱۴) — فایل‌های قدیمی‌تر حذف می‌شوند.
set -euo pipefail

cd "$(dirname "$0")/.."

DEST_DIR="${1:-backups}"
RETENTION_DAYS="${RETENTION_DAYS:-14}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
STORAGE_ROOT="${SHM_STORAGE__ROOT:-/srv/sales-hub/storage}"

# DSN: از محیط یا .env پروژه
DSN="${SHM_DATABASE__URL:-}"
if [[ -z "$DSN" && -f .env ]]; then
  DSN="$(grep -E '^SHM_DATABASE__URL=' .env | head -1 | cut -d= -f2- | tr -d '"')"
fi
if [[ -z "$DSN" ]]; then
  echo "خطا: SHM_DATABASE__URL تنظیم نشده (متغیر محیط یا .env)" >&2
  exit 1
fi

mkdir -p "$DEST_DIR"
PG_FILE="$DEST_DIR/pg_$STAMP.dump"
ST_FILE="$DEST_DIR/storage_$STAMP.tar.gz"

echo "[backup] دیتابیس → $PG_FILE"
pg_dump --format=custom --no-owner --no-privileges "$DSN" > "$PG_FILE"

if [[ -d "$STORAGE_ROOT" ]]; then
  echo "[backup] storage ($STORAGE_ROOT) → $ST_FILE"
  tar -czf "$ST_FILE" -C "$(dirname "$STORAGE_ROOT")" "$(basename "$STORAGE_ROOT")"
else
  echo "[backup] هشدار: storage در $STORAGE_ROOT نیست؛ فقط دیتابیس پشتیبان شد" >&2
fi

# نگهداری چرخشی
echo "[backup] پاک‌سازی نسخه‌های قدیمی‌تر از $RETENTION_DAYS روز"
find "$DEST_DIR" -name 'pg_*.dump' -mtime "+$RETENTION_DAYS" -delete
find "$DEST_DIR" -name 'storage_*.tar.gz' -mtime "+$RETENTION_DAYS" -delete

echo "[backup] انجام شد:"
ls -lh "$PG_FILE" 2>/dev/null
[[ -f "$ST_FILE" ]] && ls -lh "$ST_FILE"
