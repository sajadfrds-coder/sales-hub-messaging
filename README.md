# Sales Hub Messaging Gateway

ماژول ارسال چندکانالهٔ **Payamgostar Sales Hub** (سند SRS نسخهٔ ۱.۰) — متصل به
وب‌سرویس SOAP پیام‌گستر، با صف پایدار (Transactional Outbox)، کنترل تکرار
(Idempotency)، Retry فقط برای خطاهای موقت، تفکیک وضعیت **UNKNOWN** در Timeout و
**همگام‌سازی مستقل CRM** (خطای ثبت سابقه هرگز باعث ارسال مجدد پیام نمی‌شود).

> **فاز R&D — پلتفرم چندمستأجری:** هر کاربر/سازمان می‌تواند اعتبارنامه‌های کانال‌های
> خودش (بله/سفیر/ایتا/روبیکا/تلگرام) و **سرور پیام‌گستر خودش** را وارد کند و کاملاً
> متصل شود — self-service کامل با verify زنده. راهنما: **[`docs/ONBOARDING.md`](docs/ONBOARDING.md)**

> زبان پیاده‌سازی: Python 3.11+ · پایگاه داده: PostgreSQL 15+ (سند، بخش ۷.۳)

> **حرفه‌ای‌سازی (v1.0.0):** CI خودکار (`.github/workflows/ci.yml` — ruff/compile/
> pytest/عملکردی روی Python 3.11 و 3.12)، استقرار یک‌دستی (`docker compose up -d`
> — postgres+migrate+api+workers+reaper)، ابزارهای عملیات (`make help`)، دستور
> `migrate` با جدول tracking و `CHANGELOG.md` کامل.

> **فعال شد (v1.1.0):** workflow روی گیت‌هاب است — تب Actions هر push/PR را
> می‌گیرد (ruff/compile/pytest/عملکردی روی Python 3.11 و 3.12 + pip-audit).
> انتشار: پوش تگ `v*` → گیت‌ها + ایمیج نسخه‌دار روی GHCR (`release.yml`).

## قرارداد خطای API (از v1.2.0)

همهٔ خطاها یک بدنهٔ یکسان دارند — کلاینت روی `error.code` شاخه می‌زند (نه پارس متن):

```json
{
  "ok": false,
  "error": {
    "code": "not_found",        // not_found|method_not_allowed|validation_error|unauthorized|conflict|rate_limited|unavailable|internal_error|…
    "message": "مسیر درخواستی یافت نشد",   // پیام فارسی انسانی
    "fields": [ {"field": "Idempotency-Key", "location": "header", "issue": "missing"} ]  // فقط 422
  },
  "detail": "…",                  // سازگاری رو به عقب با کلاینت‌های قدیمی
  "request_id": "ab12cd34ef56"    // هم در بدنه، هم در هدر X-Request-ID — برای پشتیبانی
}
```

* هر پاسخ خطا `X-Request-ID` دارد؛ لاگ سرور با همان `request_id` جست‌وجوپذیر است.
* `429` همیشه `Retry-After` دارد (وب‌هوک: 1s)؛ `503`ها هم (`Retry-After: 30/60`).
* 500 هرگز متن استثنای داخلی را نشان نمی‌دهد — فقط `request_id` بفرستید، سرور traceback کامل دارد.
* راستی‌آزمایی خودکار: `scripts/api_ux_audit.py` (گیت CI) — هر رگرسیون قرارداد = شکست CI.
> راهنمای عملیات: **[`docs/RUNBOOK.md`](docs/RUNBOOK.md)**

---

## ۱) وضعیت کانال‌ها (خلاصهٔ فنی — جزئیات در `docs/ARCHITECTURE.md`)

| کانال | ارسال از «حساب شخصی» | مسیر رسمی قابل اتکا | نکات کلیدی |
|---|---|---|---|
| **بله (Bot API)** | ❌ API عمومی ندارد | Bot API ([docs.bale.ai](https://docs.bale.ai)) — ساخت بات با [@BotFather](https://ble.ir/botfather) | ساختار تلگرام‌مانند؛ سقف فایل ۵۰MB؛ محدودیت نرخ API معمولی «تعاملی» است → برای اطلاع‌رسانی، **API کسب‌وکاری** `tapi.bale.ai/business/bot{TOKEN}` (⚠️ فایل فقط با `file_id` — bootstrap خودکار از لاین معمولی) |
| **بله (سفیر)** ⭐ | — | **سرویس سفیر** ([docs.bale.ai/safir](https://docs.bale.ai/safir)) — `safir.bale.ai/api/v3` | ارسال سازمانی **با شماره موبایل** (بدون نیاز به start بات)؛ ⭐ idempotency رسمی با `request_id`؛ آپلود تا ۵۰۰MB؛ خطای 17 یعنی «مشتری بله ندارد»؛ خطای 20 یعنی «اعتبار کافی نیست» — مسیر پیشنهادی برای ارسال CRM |
| **SMS.ir (پیامک واقعی)** | — | پنل SMS.ir شرکت [IPeCompany](https://github.com/IPeCompany) — `api.sms.ir/v1` (پکیج رسمی [SmsPanelV2.Python](https://github.com/IPeCompany/SmsPanelV2.Python)) | پیامک GSM به **هر شماره‌ای حتی بدون بله**؛ هدر `X-API-KEY`؛ فقط-متن (فایل ندارد → متن با لینک استارت ربات)؛ `verify` با `GET /v1/credit/` |
| **ایتا** | ❌ | EitaaYar API ([مستند رسمی](https://github.com/eitaa/Documentation)) | ارسال فقط با «اجازهٔ کاربر» (Start/لینک مستقیم)؛ سیستم **اعتبار پیام** (۵۰هزار پیام رایگان اولیه)؛ شناسهٔ پیام باز نمی‌گردد |
| **روبیکا** | ❌ | Bot API v3 ([rubika.ir/botapi](https://rubika.ir/botapi)) | `POST botapi.rubika.ir/v3/{token}/{method}`؛ ارسال فایل دومرحله‌ای `upload` → `sendMessage{file_inline}`؛ رویدادها با getUpdates/webhook |
| **تلگرام (بات)** | — | [Bot API](https://core.telegram.org/bots/api) | پایدارترین مسیر؛ ~۳۰ پیام/ثانیه کل و ~۱ پیام/ثانیه به هر چت؛ سقف ۵۰MB؛ کاربر باید بات را start کرده باشد؛ **از سرور ایران نیاز به proxy دارد** |
| **تلگرام (حساب شخصی)** | ✅ MTProto (رسمی/باز) | `api_id`/`api_hash` از y.telegram.org](https://my.telegram.org) | فقط به‌صورت آداپتور ایزوله و با ریسک‌های ضداسپم (FloodWait/PeerFlood)؛ Telethon فعال است (مخزن GitHub آرشیو/مهاجرت‌یافته)؛ Pyrogram آرشیو شده → fork فعال kurigram |

**سیاست:** روش‌های غیررسمی (session scraping، شبیه‌ساز مرورگر، reverse-engineering)
در طراحی ممنوع‌اند — تحلیل کامل ریسک در `docs/ARCHITECTURE.md`.

## ۲) معماری در یک نگاه

```
┌────────────────────────── Sales Hub (موجود) ──────────────────────────┐
│  CRM Connector (Identity/BusinessNote)      UI ارسال کارشناس          │
└───────────┬───────────────────────────────────────────┬─────────────┘
            │ SOAP                                      │ POST /api/v1/send-requests
            ▼                                           ▼ (Idempotency-Key)
┌──────────────────── Messaging Gateway (این پکیج) ──────────────────┐
│  Outbox (PostgreSQL) ── claim با FOR UPDATE SKIP LOCKED ──▶ SendWorker│
│      │                                    TenantAdapterRegistry     │
│      │ پس از نتیجهٔ «پایانی» هر مقصد      (آداپتور هر مستأجر)         │
│      ▼                                                             │
│  crm_activity_sync ──▶ CrmSyncWorker ──▶ TenantCrmResolver ──▶      │
│  (مستقل از ارسال!)    (retry فقط همین صف)  Payamgostar SOAP         │
│                                     (سرور پیام‌گستر خودِ هر مستأجر)   │
└─────────────────────────────────────────────────────────────┘
```

سه قانون طلایی پیاده‌سازی‌شده:

1. **Idempotency**: `send_requests.idempotency_key` یونیک → کلیک تکراری درخواست جدید نمی‌سازد؛ هر مقصد فقط یک ردیف `crm_activity_sync` دارد (`UNIQUE(target_id)`).
2. **UNKNOWN-safe Retry**: Timeout پس از ارسال درخواست هرگز «تکرار خودکار» نمی‌شود؛ خطاها به permanent/transient/unknown کلاس‌بندی می‌شوند و فقط transient با backoff (و احترام به `retry_after`) تکرار می‌شود.
3. **تفکیک CRM**: «ارسال پیام» و «ثبت سابقه» دو چرخهٔ عمر مستقل دارند؛ خطای CRM فقط در صف همگام‌سازی retry می‌شود (FR-036).

## ۳) نصب و راه‌اندازی

```bash
# ۱) نصب (با extraهای موردنیاز)
pip install -e ".[api,crm]"
pip install -e ".[telegram-user]"     # فقط اگر MTProto فعال است

# ۲) دیتابیس — مایگریشن‌ها با جدول tracking (idempotent؛ اجرای مکرر بی‌خطر)
python -m sales_hub_messaging migrate
# جایگزین دستی (قدیمی): for f in migrations/*.sql; do psql "$SHM_DATABASE__URL" -f "$f"; done

# ۳) تنظیمات
cp .env.example .env   # MASTER_KEY و INTERNAL_TOKEN را کامل کنید

# ۴) سرویس‌ها — حالت چندمستأجری (فاز R&D)
python -m sales_hub_messaging api
python -m sales_hub_messaging send-worker --multi-tenant
python -m sales_hub_messaging crm-sync-worker --multi-tenant
python -m sales_hub_messaging reaper

#    (یا حالت legacy تک‌کاربره: بدون --multi-tenant و با توکن‌های .env)
python -m sales_hub_messaging send-worker --channels bale,eitaa,rubika
python -m sales_hub_messaging crm-sync-worker
```

تست سریع یک کانال (ابزار گام‌های POC):

```bash
python -m sales_hub_messaging probe --channel bale --to <chat_id> --text "تست"
python -m sales_hub_messaging probe --channel eitaa --to <eitaa_id> --file catalog.pdf
```

## ۴) نمونهٔ API داخلی

```bash
curl -X POST http://localhost:8080/api/v1/send-requests \
  -H "Idempotency-Key: inv-2026-12-08-0001" \
  -H "X-Internal-Token: ..." -H "Content-Type: application/json" \
  -d '{
    "crm_identity_id": "11111111-2222-3333-4444-555555555555",
    "message_text": "سلام؛ کاتالوگ جهت بررسی ارسال شد.",
    "files": [{"document_version_id": "v1", "storage_key": "2026/12/uuid.pdf",
               "file_name": "catalog.pdf", "size_bytes": 1048576}],
    "targets": [{"platform": "eitaa", "contact_id": "<uuid>"}]
  }'
# پاسخ: 202 → {"created": true, "request_id": "...", "status": "QUEUED", ...}
```

## ۵) کمپین هوشمند — ارسال به همهٔ مخاطبین CRM با انتخاب خودکار کانال

خواستهٔ اصلی محصول: «هر مخاطبی که در CRM ثبت شده و پرونده‌اش شماره تلفن دارد،
پیام بگیرد — اگر بات را استارت کرده بود از ربات؛ اگر نه، پیام استارت و فایل
خودکار به شماره‌اش پیامک شود.»

### جریان کامل (حل مشکل کلد-استارت تا آخر)

```
سینک مخاطبین (Payamgostar → crm_contacts؛ شمارهٔ موبایل نرمال‌شده)
   ↓
کمپین (mode=auto) — برای هر مخاطب:
   ├── بات را استارت کرده؟  → ارسال با Bot API (متن + فایل در چت بات)
   └── استارت نکرده؟        → پیامک به شماره‌اش (انتخاب شما):
        • sms_platform=bale_safir (پیش‌فرض): فایل تا ۵۰۰MB + زیرنویس
          + لینک استارت (داخل شبکهٔ بله؛ فقط کاربران بله)
        • sms_platform=smsir: پیامک واقعی GSM (پنل IPeCompany) فقط-متن
          با لینک استارت (هر شماره‌ای، حتی بدون بله)
   ↓
لینک استارت فقط روی «اولین پیام» هر مخاطب: https://ble.ir/<bot>?start=<ref>
   ↓
کاربر روی لینک پیامک‌شده کلیک می‌کند → /start <ref_code> به بات می‌رسد
   ↓
وب‌هوک (POST /api/v1/webhooks/bale/<secret>) → chat_id خودکار به همان
مشتری CRM متصل + ردپای STARTED + پیام خوش‌آمد
   ↓
کمپین‌های بعدی: مسیر همان مخاطب خودکار «بات» می‌شود (بدون هزینه پیامک)
```

### اجرای کمپین

```bash
# پیش‌نمایش بدون ارسال (dry-run):
python -m sales_hub_messaging campaign --message "کاتالوگ جدید" \
    --file catalog.pdf --mode auto --auto-consent --dry-run

# اجرای واقعی (پیامکِ فایل‌دار سفیر بله):
python -m sales_hub_messaging campaign --message "کاتالوگ جدید" \
    --file catalog.pdf --mode auto --auto-consent

# پیامک واقعی برای شماره‌های بدون بله (فقط-متن + لینک استارت):
python -m sales_hub_messaging campaign --message "دعوت به دریافت کاتالوگ" \
    --mode auto --sms-channel smsir --auto-consent
# --mode auto | bot_only | sms_only
```

از API (مدیر پلتفرم یا خودِ مستأجر):

```bash
curl -X POST http://localhost:8080/api/v1/campaigns \
  -H "Idempotency-Key: camp-2026-12-08-001" \
  -H "X-Internal-Token: ..." -H "Content-Type: application/json" \
  -d '{
    "message_text": "سلام؛ کاتالوگ جهت بررسی ارسال شد.",
    "files": [{"document_version_id": "v1", "storage_key": "2026/12/uuid.pdf",
               "file_name": "catalog.pdf", "size_bytes": 1048576}],
    "routing": {"mode": "auto", "bot_platform": "bale", "sms_platform": "bale_safir"},
    "audience": {"q": "", "limit": 2000},
    "auto_consent": true, "dry_run": false
  }'
# مستأجر خودش: POST /api/v1/me/campaigns (هدر X-API-Key)
# پاسخ: {"created": true, "request_id": "...",
#        "stats": {"via_bot": 12, "via_sms": 340, "skipped_no_phone": 9, ...}}
```

* `auto_consent: true` = تصمیم صریح شما برای ثبت رضایت مخاطبین سینک‌شدهٔ CRM
  (بدون آن، مخاطب بدون رضایت ارسال نمی‌شود — سیاست رضایت سیستم دست‌نخورده است).
* سابقهٔ هر مشتری در پیام‌گستر روی «پروندهٔ خودِ همان مشتری» ثبت می‌شود
  (نه روی صاحب کمپین).
* پیام بدون فایل هم مجاز است (کمپین فقط-متن؛ مثلاً دعوت به استارت).
* `sms_platform=smsir` با فایل مجاز نیست (پیامک واقعی پیوست ندارد) — خطای
  422 با راهنمای مسیر درست.

### فعال‌سازی وب‌هوک استارت (یک‌بار)

```bash
# SHM_API__PUBLIC_BASE_URL=https://shm.mycompany.ir  در .env
# سپس مستأجر:
curl -X POST http://localhost:8080/api/v1/me/connections/bale/webhook \
  -H "X-API-Key: ..."
# → {"webhook_url": "https://.../api/v1/webhooks/bale/whk_...", "registered": true}
# استقرار تک‌کاربره: SHM_API__WEBHOOK_SECRET=<راز> و همان مسیر وب‌هوک.
```

## ۶) نگاشت وضعیت‌ها (سند، بخش ۱۰.۳)

| ردیف | وضعیت‌ها |
|---|---|
| `send_target_items.status` | PENDING → SENDING → ACCEPTED / FAILED / UNKNOWN / CANCELLED |
| `crm_activity_sync.status` | PENDING → SYNCING → SYNCED / FAILED / NEEDS_REVIEW |
| کلاس خطا | `permanent` (بدون retry) · `transient` (retry با backoff) · `unknown` (بدون retry خودکار) |

## ۷) ساختار پکیج

```
src/sales_hub_messaging/
├── config.py              پیکربندی (SHM_* در .env)
├── security.py            رمزنگاری Fernet توکن/handle + sha256 lookup
├── domain/
│   ├── enums.py           Channel/ItemStatus/ErrorClass/SyncStatus...
│   └── ports.py           MessagingAdapter, CrmGateway, SendError(3 کلاس)
├── adapters/              پیاده‌سازی هر کانال (Bale×2/Eitaa/Rubika/TG Bot/TG User)
│   ├── bale.py            Bot API بله (لاین معمولی/کسب‌وکاری + bootstrap فایل)
│   ├── bale_safir.py      ⭐ سفیر بله — ارسال با شماره موبایل (request_id رسمی)
│   ├── smsir.py            ⭐ پیامک واقعی GSM — پنل SMS.ir شرکت IPeCompany (github.com/IPeCompany)
│   └── http_base.py       نقشهٔ خطا: 429/5xx/timeout → transient/unknown
├── sending/
│   ├── outbox.py          صف + idempotency + claim + finalize + ساخت CRM sync
│   ├── campaign.py        ⭐ کمپین هوشمند — مسیریابی خودکار (بات/پیامک) مخاطبین CRM
│   ├── start_link.py      لینک استارت ربات (حل کلد-استارت؛ فقط اولین پیام هر مقصد)
│   ├── worker.py          ارسال، pacing per (مستأجر, کانال)، backoff، تفکیک UNKNOWN
│   ├── reaper.py          worker_lost → UNKNOWN، consent_revoked → CANCELLED
│   └── reconcile.py       ⭐ گزارش تحویل SMS.ir — UNKNOWN → قطعی + سابقهٔ CRM
├── crm/payamgostar.py     ⭐ ثبت سابقهٔ مشتری — REST-first (note/create) + SOAP پشبان + dedup
├── crm_sync/
│   ├── worker.py          worker ثبت سابقه در پروندهٔ مشتری (per-tenant gateway)
│   ├── backfill.py        انتقال سوابق — تاریخچهٔ بله/سفیر/پیامک → صف CRM
│   └── render.py          رندر سابقهٔ ورودی/خروجی (BusinessNote فارسی)
├── tenancy/               ⭐ فاز R&D: چندمستأجری
│   ├── store.py           مستأجران/کلیدهای API/اتصال‌ها/CRM رمزنگاری‌شده
│   ├── adapters.py        TenantAdapterRegistry — آداپتور اختصاصی هر مستأجر
│   └── crm.py             TenantCrmResolver — گیت‌وی SOAP هر مستأجر
└── api/
    ├── app.py             FastAPI داخلی (/api/v1 + /campaigns)
    ├── onboarding.py      ⭐ self-service مستأجران (/tenants, /me/*, /me/campaigns)
    └── webhooks.py        ⭐ وب‌هوک استارت ربات — اتصال خودکار chat_id به مشتری CRM
```

## ۸) سینک «سابقهٔ مشتری» (بله/سفیر/پیامک ↔ پیام‌گستر) + ربات + reconcile

هر تماس با مشتری در **پروندهٔ مشتری پیام‌گستر** (BusinessNote) ثبت می‌شود — فقط
کانال‌های مجاز (بله، سفیر، پیامک SMS.ir)؛ ایتا/روبیکا/تلگرام هرگز سینک نمی‌شوند
حتی اگر در پیکربندی بیایند:

- **خروجی** — پایانِ هر مقصد COMPLETED/UNKNOWN → سابقهٔ غنی (متن، فایل‌ها، وضعیت
  تحویل، شناسهٔ پیام، کد پیگیری). FAILED/CANCELLED سابقهٔ کاذب نمی‌سازند.
- **ورودی** — هر پیام واقعی مشتری در بله (سؤال/پاسخ) و خودِ /start → سابقهٔ
  «پیام دریافتی/استارت ربات» با زمانِ واقعی پیام؛ فقط مخاطبِ بسته‌شدهٔ GRANTED.
- **انتقال سوابق (backfill)** — تاریخچهٔ موجود از DB خودمان بازپخش می‌شود:

```bash
python -m sales_hub_messaging crm-backfill --tenant <uuid> --days 30
python -m sales_hub_messaging crm-backfill --tenant <uuid> --days 30 --until-drained
# یا از API: POST /api/v1/crm-sync-backfill  {"days": 30, "include_starts": true}
```

ایمنی‌های سینک (آپدیت سنگین سوم): پاکت `{"Success": false}` با HTTP 200 =
خطای قطعی (نه SYNCED کاذب)؛ استعلام dedup فقط روی تلاش دوم به بعد (بدون
کله‌زنی CRM در انتقال سوابق بزرگ)؛ ردیف‌های بدون identity پیام‌گستر هرگز صف
نمی‌شوند؛ سابقهٔ خالی (بدون متن و فایل) skip می‌شود؛ rerun تا تخلیه کامل
idempotent است.

- **وضعیت صف** — `GET /api/v1/crm-sync-queue` (شمارش هر وضعیت + آخرین خطا +
  `stuck_syncing` برای ردیف‌های SYNCINGِ گیرکرده + سن قدیمی‌ترین PENDING)؛
  خط‌زمانی پروندهٔ یک مخاطب — `GET /api/v1/contacts/{id}/crm-history`؛
  ردیف NEEDS_REVIEW پس از رفع علت — `POST /api/v1/crm-sync/{row_id}/retry`.
- **worker ثبت در پرونده** — `python -m sales_hub_messaging crm-sync-worker`
  (REST-first: note/create با تشخیص خودکار مسیر/فیلد؛ SOAP پشبان برای نصب‌های
  قدیمی). dedup با `dedup_marker = idempotency_key` → retry بعد از timeout
  یادداشت تکراری نمی‌سازد. خاموش‌کردن نوشتن: `SHM_CRM__WRITE_BACK_ENABLED=false`.
- **دستورهای ربات بله** — `/help`/«راهنما» (پاسخ راهنما)، `/stop`/«لغو»
  (لغو رضایت + لغو فوری ارسال‌های در صف؛ **بدون هیچ پیام پاسخی** — compliance).
  پاسخ خودکار به بقیهٔ پیام‌ها پیش‌فرض خاموش است:
  `SHM_API__BOT_AUTO_REPLY_TEXT="پیام شما ثبت شد؛ به‌زودی پاسخ می‌دهیم."`
- **Reconcile تحویل پیامک** — آیتم‌های UNKNOWN پیامک با گزارش رسمی SMS.ir
  (`GET /v1/send/{message_id}/` از پکیج مرجع IPeCompany) قطعی می‌شوند:
  «رسیده به گوشی» → ACCEPTED + سابقهٔ CRM؛ «فیلتر/نرسیدهٔ قطعی» → FAILED؛
  بقیه صبر می‌کنند تا افق ۴۸ ساعت. طبقه‌بندی محافظه‌کارانه است و مقدار
  ناشناخته هرگز FAILED نمی‌سازد:

```bash
python -m sales_hub_messaging sms-reconcile            # daemon (هر ۱۲۰s)
python -m sales_hub_messaging sms-reconcile --once     # برای cron/systemd
```

### کنترل اعتبار پیامک (آپدیت سنگین سوم)

- **پارت‌سنج + سقف پارت** — متن فارسی ۶۷ کاراکتر/پارت است؛ متن بلند تا ۱۴ پارت
  (۱۴ برابر کسر اعتبار) می‌شد. کپشن مقصدهای پیامک به سقف
  `SHM_SMSIR__MAX_PARTS` (پیش‌فرض ۳) کوتاه می‌شود — **کد پیگیری هرگز حذف
  نمی‌شود**. (0 = بدون سقف؛ توصیه نمی‌شود.)
- **بودجهٔ روزانهٔ پیامک** — `SHM_SMSIR__DAILY_SMS_BUDGET` (تعداد آیتم/روز/مستأجر؛
  پیش‌فرض 0=خاموش). پس از پرشدن سهمیه، worker ارسال پیامک را متوقف می‌کند و
  آیتم‌ها در صف می‌مانند (بدون سوزاندن attempt) تا ریست شبانه خودکار ادامه یابد.
- **برآورد پیش از شلیک** — خروجی کمپین (dry-run و واقعی) `estimated_sms_credits`
  دارد: چند کسر اعتبار در پیش است، قبل از ارسال.
- مکانیزم‌های ضد-دوبل موجود: idempotency سطح درخواست، dedup گیرندهٔ ۵ثانیه‌ای
  در worker، UNKNOWN بدون ارسال مجدد (فقط reconcile)، رضایتِ لغوشده هرگز ارسال
  نمی‌شود.

## ۹) مراجع رسمی

- پیام‌گستر — پورتال وب‌سرویس: <https://developer.payamgostar.com/soap-docs/>
- بله — مستندات Bot API: <https://docs.bale.ai> (فارسی) · BotFather: <https://ble.ir/botfather>
- ایتا — مستند رسمی ارسال: <https://github.com/eitaa/Documentation> · پنل: <https://eitaayar.ir>
- روبیکا — Bot API: <https://rubika.ir/botapi>
- تلگرام — Bot API: <https://core.telegram.org/bots/api> · MTProto: <https://core.telegram.org/api#mtproto> · api_id: <https://my.telegram.org>

چک‌لیست عملی POC: **[`docs/CHANNELS-POC-CHECKLIST.md`](docs/CHANNELS-POC-CHECKLIST.md)**
تحلیل کامل ریسک/معماری: **[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)**
راهنمای Onboarding خودخدمت مستأجران (فاز R&D): **[`docs/ONBOARDING.md`](docs/ONBOARDING.md)**
بررسی صفر تا صد مستندات بله (سه لاین Bot/Business/سفیر + جدول کامل تفاوت‌ها):
**[`docs/bale-api-review.md`](docs/bale-api-review.md)**
