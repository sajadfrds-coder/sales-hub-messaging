#!/usr/bin/env bash
# بازیابی از پشتیبان — دیتابیس و (اختیاری) storage
# ⚠️ محتاط: بازیابی، محتوای فعلی دیتابیس/استوریج را بازنویسی می‌کند.
#   RUNBOOK بخش «بازیابی فاجعه»: توقف سرویس‌ها → بازیابی → migrate → اجرا.
#
# استفاده:
#   ./scripts/restore.sh backups/pg_YYYYMMDDTXXXXXXZ.dump [backups/storage_....tar.gz]
#   DSN از SHM_DATABASE__URL (محیط یا .env) خوانده می‌شود.
set -euo pipefail

cd "$(dirname "$0")/.."

PG_FILE="${1:-}"
ST_FILE="${2:-}"
STORAGE_ROOT="${SHM_STORAGE__ROOT:-/srv/sales-hub/storage}"

if [[ -z "$PG_FILE" || ! -f "$PG_FILE" ]]; then
  echo "خطا: مسیر فایل pg_dump را بدهید؛ مثال:" >&2
  echo "  ./scripts/restore.sh backups/pg_20260101T000000Z.dump [backups/storage_20260101T000000Z.tar.gz]" >&2
  exit 1
fi

DSN="${SHM_DATABASE__URL:-}"
if [[ -z "$DSN" && -f .env ]]; then
  DSN="$(grep -E '^SHM_DATABASE__URL=' .env | head -1 | cut -d= -f2- | tr -d '"')"
fi
if [[ -z "$DSN" ]]; then
  echo "خطا: SHM_DATABASE__URL تنظیم نشده (متغیر محیط یا .env)" >&2
  exit 1
fi

# تأیید دو مرحله‌ای — بازیابی مخرب است
TARGET_DB="${DSN##*/}"  # هرچیز بعد از آخرین / = نام دیتابیس
read -r -p "بازیابی «$(basename "$PG_FILE")» روی دیتابیس «$TARGET_DB» — ادامه؟ (بله/NO): " CONFIRM
if [[ "$CONFIRM" != "بله" ]]; then
  echo "لغو شد."
  exit 1
fi

echo "[restore] دیتابیس ← $PG_FILE"
pg_restore --clean --if-exists --no-owner --no-privileges --dbname="$DSN" "$PG_FILE"

if [[ -n "$ST_FILE" ]]; then
  if [[ ! -f "$ST_FILE" ]]; then
    echo "خطا: فایل storage یافت نشد: $ST_FILE" >&2
    exit 1
  fi
  echo "[restore] storage ← $ST_FILE → $STORAGE_ROOT"
  mkdir -p "$STORAGE_ROOT"
  tar -xzf "$ST_FILE" -C "$(dirname "$STORAGE_ROOT")"
fi

echo "[restore] مایگریشن‌های بعد از نسخهٔ پشتیبان اعمال می‌شوند (idempotent):"
python3 -m sales_hub_messaging migrate || {
  echo "هشدار: migrate ناموفق — SHM_DATABASE__URL را چک کنید (دستور بالا را دستی اجرا کنید)" >&2
}
echo "[restore] انجام شد — سرویس‌ها را بالا بیاورید: make docker-up  یا  make api"
