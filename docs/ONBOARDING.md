# Onboarding خودخدمت مستأجران (فاز R&D)

هر کاربر/سازمان می‌تواند **اعتبارنامه‌های کانال‌های خودش** و **سرور
پیام‌گستر خودش** را وارد کند و کاملاً متصل شود — بدون دخالت اپراتور پلتفرم.

همهٔ نمونه‌ها با `API=http://localhost:8080` هستند.

---

## گام ۰) راه‌اندازی پلتفرم (یک‌بار — اپراتور)

```bash
# ۱) migrationها (001 هسته + 002 چندمستأجری)
psql "$SHM_DATABASE__URL" -f migrations/001_init.sql
psql "$SHM_DATABASE__URL" -f migrations/002_multitenancy.sql

# ۲) MASTER_KEY (رمزنگاری Fernet اعتبارنامه‌ها — الزامی در تولید)
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# → SHM_SECURITY__MASTER_KEY در .env

# ۳) توکن مدیر پلتفرم → SHM_API__INTERNAL_TOKEN در .env

# ۴) سرویس‌ها در حالت چندمستأجری
python -m sales_hub_messaging api
python -m sales_hub_messaging send-worker --multi-tenant
python -m sales_hub_messaging crm-sync-worker --multi-tenant
python -m sales_hub_messaging reaper
```

---

## گام ۱) ساخت مستأجر (مدیر پلتفرم)

```bash
curl -X POST $API/api/v1/tenants \
  -H "X-Internal-Token: $ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"display_name": "شرکت نمونه", "slug": "nemune"}'
```

پاسخ — **کلید API فقط همین یک‌بار نمایش داده می‌شود**:

```json
{
  "tenant_id": "b91f4c2e-....",
  "slug": "nemune",
  "display_name": "شرکت نمونه",
  "api_key": "shm_live_XXXX...XXXX",
  "warning": "این کلید فقط یک‌بار نمایش داده می‌شود؛ آن را ذخیره کنید."
}
```

از این به بعد همهٔ فراخوانی‌های مستأجر با `X-API-Key: $TENANT_KEY` انجام
می‌شود (توکن مدیر دیگر لازم نیست).

---

## گام ۲) ثبت اعتبارنامه‌های کانال‌ها (مستأجر)

هر کانال فقط فیلدهای الزامی خودش را می‌خواهد؛ نتیجه با یک **verify زنده**
(متد بدون-هزینهٔ رسمی همان کانال مثل `getMe`) همان لحظه بررسی می‌شود:

```bash
curl -X PUT $API/api/v1/me/connections \
  -H "X-API-Key: $TENANT_KEY" -H "Content-Type: application/json" \
  -d '{"platform": "bale", "credentials": {"token": "123456:ABC-DEF..."}}'
```

فیلدهای هر پلتفرم:

| platform | credentials (الزامی) | اختیاری |
|---|---|---|
| `bale` | `token` | `business_mode`, `upload_chat_id`, `proxy`, `min_interval_s`, `max_document_mb` |
| `bale_safir` | `access_key`, `bot_id` | `proxy`, `min_interval_s`, ... |
| `eitaa` | `token` | ... |
| `rubika` | `token` | ... |
| `telegram_bot` | `token` | `proxy` (از ایران الزامی) |
| `telegram_user` | `api_id`, `api_hash`, `session_string` | `proxy`, `flood_sleep_threshold_s` |

پاسخ:

```json
{"connection_id": "...", "platform": "bale", "verified": true,
 "detail": "توکن بله معتبر است (بازو @mybot — لاین معمولی)"}
```

مدیریت اتصال‌ها:

```bash
curl $API/api/v1/me/connections -H "X-API-Key: $TENANT_KEY"          # فهرست
curl -X DELETE $API/api/v1/me/connections/eitaa -H "X-API-Key: $TENANT_KEY"
```

## گام ۳) ثبت سرور پیام‌گستر خودِ مستأجر

```bash
curl -X PUT $API/api/v1/me/crm-config \
  -H "X-API-Key: $TENANT_KEY" -H "Content-Type: application/json" \
  -d '{"wsdl_url": "https://crm.shirkooh.ir/XRMService/IBusinessNote.svc?wsdl",
       "username": "svc_saleshub", "password": "***",
       "crm_object_type_code": "BusinessNote"}'
```

پاسخ (verify = بارگذاری WSDL + فهرست سرویس‌ها):

```json
{"verified": true, "detail": "WSDL معتبر است؛ سرویس‌ها: SaveBusinessNote, ..."}
```

> اعتبار username/password با اولین ثبت واقعی سابقه قطعی می‌شود؛ خطای
> احراز هویت با پیام روشن به `NEEDS_REVIEW` می‌رود (بدون retry بی‌پایان).
> ⚠️ حتی اگر CRM مستأجر ثبت نشده باشد، **ارسال پیام به‌درستی انجام
> می‌شود**؛ فقط ثبت سابقه تا پیکربندی CRM در `NEEDS_REVIEW` منتظر می‌ماند.

## گام ۴) مشتریان و رضایت

```bash
# ثبت مقصد (chat_id / user_guid / phone بسته به کانال)
curl -X POST $API/api/v1/me/contacts \
  -H "X-API-Key: $TENANT_KEY" -H "Content-Type: application/json" \
  -d '{"crm_identity_id": "11111111-2222-3333-4444-555555555555",
       "platform": "eitaa", "handle": "eitar_id", "verify": true}'

# ثبت رضایت (Start / اجازه) — بدون این، ارسال 409 می‌دهد
curl -X POST $API/api/v1/me/contacts/$CONTACT_ID/consent \
  -H "X-API-Key: $TENANT_KEY" -H "Content-Type: application/json" \
  -d '{"action": "grant"}'
```

## گام ۵) ارسال

```bash
curl -X POST $API/api/v1/send-requests \
  -H "X-API-Key: $TENANT_KEY" \
  -H "Idempotency-Key: inv-0001" -H "Content-Type: application/json" \
  -d '{
    "crm_identity_id": "11111111-2222-3333-4444-555555555555",
    "message_text": "سلام؛ کاتالوگ جهت بررسی.",
    "files": [{"document_version_id": "v1", "storage_key": "2026/12/u.pdf",
               "file_name": "catalog.pdf", "size_bytes": 1048576}],
    "targets": [{"platform": "eitaa", "contact_id": "$CONTACT_ID"}]
  }'
```

نکته‌های امنیتی چندمستأجری:

* `Idempotency-Key` به‌صورت خودکار با `tenant_id` پیشوند می‌شود — دو
  مستأجر با کلید یکسان هرگز تداخل نمی‌کنند.
* مقصد متعلق به مستأجر دیگر از دید این مستأجر «یافت‌نشده» است (404).
* اعتبارنامه‌ها با Fernet رمزنگاری و در پاسخ‌ها هرگز بازنمی‌گردند.

## جدول نقاط پایانی

| روش | مسیر | احراز هویت |
|---|---|---|
| POST | `/api/v1/tenants` | مدیر |
| GET | `/api/v1/tenants` | مدیر |
| POST | `/api/v1/tenants/{id}/api-keys` | مدیر |
| PUT/GET | `/api/v1/me/connections` | مستأجر |
| DELETE | `/api/v1/me/connections/{platform}` | مستأجر |
| PUT/GET | `/api/v1/me/crm-config` | مستأجر |
| POST | `/api/v1/me/contacts` (+ `/{id}/consent`) | مستأجر |
| POST | `/api/v1/send-requests` | مدیر **یا** مستأجر |
| GET | `/api/v1/send-requests/{id}` | مدیر |
| GET | `/api/v1/crm-sync/{target_id}` | مدیر |
