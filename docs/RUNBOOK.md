# RUNBOOK — کتاب عملیات Sales Hub Messaging

راهنمای عملیاتی «وقتی چیزی خراب شد»: علامت → علت محتمل → دستور تشخیص → اقدام.
همهٔ دستورها از ریشهٔ مخزن؛ پیکربندی از `.env` (پیشوند `SHM_`).

## ۱) نقشهٔ سرویس‌ها و سلامت پایه

| سرویس | نقش | علامت زنده بودن |
|---|---|---|
| api | API داخلی + وب‌هوک بله | `GET /healthz` → `{"ok":true,"db":true}` |
| send-worker | ارسال از صف outbox | لاگ `processed ...`؛ متریک `shm_sends_total` رشد می‌کند |
| crm-sync-worker | سابقهٔ بله → پیام‌گستر | متریک `shm_crm_note_write_total{result=created}` |
| reaper | جاروی صف‌های گیرکرده | متریک `shm_reaper_sweep_total` / لاگ warning در هر sweep |
| postgres | صف و داده | `make docker-logs postgres` |

سلامت کامل: `curl -s localhost:8080/readyz` — DB و storage و عمق صف را یک‌جا
می‌دهد؛ 503 یعنی جزء بحرانی ناسالم است (جزئیات در body پاسخ).

```bash
make docker-up          # بالا آوردن کامل با ترتیب درست (migrate اول)
curl -s localhost:8080/healthz
curl -s localhost:8080/readyz
make docker-logs        # لاگ زندهٔ همهٔ سرویس‌ها
```

## ۲) سناریوهای خرابی رایج

### ۲-۱) پیام‌ها ارسال نمی‌شوند؛ صف انباشته شده
تشخیص:
```bash
curl -s localhost:8080/readyz | python3 -m json.tool   # outbox_pending
curl -s localhost:8080/api/v1/crm-sync-queue -H "X-Internal-Token: $SHM_API__INTERNAL_TOKEN"
```
- `outbox_pending` بالا و `shm_sends_total` ثابت → **send-worker مرده**:
  `docker compose ps`؛ اگر exited → `docker compose logs --tail=200 send-worker`
  و بالا آوردن مجدد. آیتم‌های `SENDING` بی‌صاحب را reaper به `UNKNOWN` می‌برد و
  reconcile SMS.ir نتیجهٔ واقعی را پیدا می‌کند — دستی کاری نکنید.
- فقط `SMSIR` مانده → بخش ۲-۳ (بودجه/اعتبار).
- فقط یک کانال → `shm_send_errors_total{channel=…,error_class=…}` ببینید:
  `RateLimited`/`Network` = موقت (خودش retry می‌شود)؛ `Forbidden`/`Auth` = توکن
  کانال منقضی → re-onboard مستأجر (`docs/ONBOARDING.md`).

### ۲-۲) وب‌هوک نمی‌رسد / 401 وب‌هوک
- `shm_webhook_rate_limited_total` رشد می‌کند → rate limit: `SHM_API__RATE_LIMIT_*`.
- لاگ `signature mismatch` → secret وب‌هوک مستأجر عوض شده؛ از onboarding دوباره verify.
- کد تکراری در لاگ (`duplicate webhook`) → طبیعی است (dedup وب‌هوک)؛ اقدام لازم نیست.

### ۲-۳) پیامک متوقف شده
- لاگ `sms budget exhausted` + متریک `shm_sms_budget_blocked_total{tenant=…}`
  → سقف روزانهٔ `SHM_SMSIR__DAILY_SMS_BUDGET` پر شده؛ تا ریست شبانه صف نگه
  داشته می‌شود (عمدی است، attempt نمی‌سوزد). افزایش سقف = تصمیم مالی، در `.env`.
- کمپشن‌های کوتاه‌شده → سقف پارت `SHM_SMSIR__MAX_PARTS` (پیش‌فرض ۳)؛ کد پیگیری
  هرگز حذف نمی‌شود.

### ۲-۴) صف CRM SYNCED کاذب یا انباشت NEEDS_REVIEW
- سنجه: `shm_crm_note_write_total{result=error}` و
  `GET /api/v1/crm-sync-queue` → `stuck_syncing`، `oldest_pending_age_s`.
- پیام‌گستر ردِ منطقی با HTTP 200 می‌دهد؛ از دور ۳ رد شدن صریح =
  `crm_note_rejected` → NEEDS_REVIEW با پیام واقعی سرور. اقدام: لاگ ردیف را
  ببینید، در پیام‌گستر دستی ثبت کنید، سپس:
  `python -m sales_hub_messaging crm-backfill --tenant <id> --until-drained`.

### ۲-۵) کرش حلقه‌ای worker بعد از استقرار
- `docker compose logs send-worker | grep -m5 "Traceback"`؛ علت معمول: متغیر
  محیط ناقص (`SHM_SECURITY__MASTER_KEY` خالی = حالت dev هشدار می‌دهد)،
  یا DSN دیتابیس. پس از اصلاح `.env`: `make docker-up`.

## ۳) پشتیبان‌گیری و بازیابی (DR)

```bash
make backup                                             # pg_dump + storage در ./backups
RETENTION_DAYS=30 make backup                           # نگهداری ۳۰ روزه
make restore FILE=backups/pg_20260101T000000Z.dump STORAGE=backups/storage_20260101T000000Z.tar.gz
```
ترتیب بازیابی: توقف سرویس‌ها (`make docker-down`) → restore (تأیید «بله»
می‌خواهد) → migrate (در خود restore اجرا می‌شود، idempotent) → `make docker-up`.
تست DR ماهانه: بازیابی روی یک دیتابیس تست، مقایسهٔ count جداول اصلی.

## ۴) لاگ و متریک

- لاگ JSON (Loki/ELK): در `.env` بگذارید `SHM_LOG_JSON=1`؛ هر خط تک‌JSON با
  `request_id` است. `SHM_LOG_LEVEL=DEBUG` فقط برای تشخیص موقت.
- ردیابی درخواست: هر پاسخ API هدر `X-Request-ID` دارد (ورودی پذیرفته، وگرنه
  تولید) — در لاگ‌های همان درخواست همان `request_id` می‌آید.
- Prometheus: `GET /metrics` فقط با کلید ادمین. سری‌های کلیدی:
  `shm_sends_total`, `shm_send_duration_seconds`, `shm_send_errors_total`,
  `shm_sms_budget_blocked_total`, `shm_api_request_duration_seconds`,
  `shm_reaper_sweep_total`, `shm_outbox_depth`, `shm_crm_sync_depth`,
  `shm_webhook_received_total`, `shm_webhook_rate_limited_total`,
  `shm_crm_note_write_total`.

## ۵) چرخش کلیدها و نسخه

- `SHM_SECURITY__MASTER_KEY`: بدون آن دسته‌های مخاطب رمزنگاری‌شده ذخیره می‌شوند؛
  چرخش = رمزگشایی با کلید قدیم + init با کلید جدید (توقف ارسال در بازه).
- `SHM_API__INTERNAL_TOKEN`: عوض کنید و سرویس‌ها را restart کنید؛ کلاینت‌های
  داخل با هدر `X-Internal-Token` جدید.
- نسخهٔ مستند: `CHANGELOG.md`؛ نسخهٔ اجرایی: `python -m sales_hub_messaging --help`
  و فیلد `version` در OpenAPI API (`/healthz` عمداً نسخه نمی‌دهد).
