# معماری Sales Hub Messaging Gateway

سند معماری — نسخهٔ ۲.۰ (افزودهٔ فاز R&D: چندمستأجری)

---

## ۱) نگاه کلی

```
┌─────────────────────── Sales Hub (موجود) ───────────────────────────┐
│  CRM Connector (Identity/BusinessNote)      UI ارسال کارشناس         │
└───────────┬───────────────────────────────────────────┬────────────┘
            │ SOAP                                      │ POST /api/v1/send-requests
            ▼                                           ▼ (Idempotency-Key)
┌────────────────────── Messaging Gateway (این پکیج) ─────────────────┐
│                                                                      │
│  Outbox (PostgreSQL, Transactional)                                  │
│    │ claim با FOR UPDATE SKIP LOCKED (چند worker بدون تداخل)          │
│    ▼                                                                 │
│  SendWorker ──(tenant, platform)──▶ TenantAdapterRegistry ──▶        │
│    │ pacing per (مستأجر, کانال)      ساخت تنبای آداپتور اختصاصی       │
│    ▼                                  Bale · Safir · Eitaa ·          │
│  نتیجهٔ پایانی هر مقصد                  Rubika · TG Bot · TG User    │
│    │                                                                │
│    ▼                                                                │
│  crm_activity_sync ──▶ CrmSyncWorker ──▶ TenantCrmResolver ──▶       │
│  (صف مستقل!)           (retry فقط همین صف)  Payamgostar SOAP        │
│                                          (سرورِ «خودِ» هر مستأجر)     │
└──────────────────────────────────────────────────────────────────────┘
```

سه قانون طلایی (غیرقابل نقض):

1. **Idempotency**: `send_requests.idempotency_key` یکتا → کلیک تکراری درخواست
   جدید نمی‌سازد؛ هر مقصد فقط یک ردیف `crm_activity_sync` دارد
   (`UNIQUE(target_id)`). در فاز R&D کلید درخواست هر مستأجر با پیشوند
   `tenant_id` sandbox می‌شود تا دو مستأجر با یک کلید مشترک هرگز روی
   درخواست هم برخورد نکنند.
2. **UNKNOWN-safe Retry**: اگر نتیجهٔ فراخوانی API «نامشخص» بماند
   (timeout پس از ارسال درخواست)، وضعیت UNKNOWN ثبت می‌شود و
   **ارسال مجدد خودکار ممنوع است** (FR-032). تنها خطاهای کلاس
   `transient` (429/5xx/شبکه) با backoff تکرار می‌شوند.
3. **تفکیک CRM**: «ارسال پیام» و «ثبت سابقه» دو چرخهٔ عمر مستقل‌اند. اگر
   ارسال موفق باشد اما ثبت BusinessNote خطا بدهد، **فقط صف
   همگام‌سازی CRM** retry می‌شود؛ پیام هرگز دوباره ارسال نمی‌شود (FR-036).

---

## ۲) الگوی Adapter — یک قرارداد، شش پیاده‌سازی

لایهٔ ارسال فقط `MessagingAdapter` را می‌شناسد (`domain/ports.py`):

```python
class MessagingAdapter(ABC):
    channel: type[Channel]
    capabilities: Capabilities          # سقف حجم فایل (اعمال pre-flight)

    async def send_text(to, text, *, idempotency_key) -> AdapterResult
    async def send_document(to, file_path, caption="", *, idempotency_key) -> AdapterResult
    async def health_check() -> bool
    async def verify_credentials() -> tuple[bool, str]   # فاز R&D: onboarding

class SendError(Exception):            # کلاس خطا = سیاست retry
    error_class: permanent | transient | unknown
```

| پیاده‌سازی | نکات کلیدی |
|---|---|
| `adapters/bale.py` | Bot API بله؛ لاین معمولی + کسب‌وکاری (`business/bot{TOKEN}`)؛ در لاین کسب‌وکاری فایل فقط `file_id` → bootstrap خودکار از لاین معمولی + `deleteMessage` پاکسازی؛ 429 با `retry_after`؛ ۵xx → transient |
| `adapters/bale_safir.py` | سفیر بله؛ ارسال با **شماره موبایل**؛ ⭐ idempotency رسمی `request_id`؛ آپلود تا ۵۰۰MB؛ خطای 17 = NotBaleUser، 20 = PaymentRequired |
| `adapters/eitaa.py` | EitaaYar؛ فقط با اجازهٔ کاربر؛ شناسهٔ پیام بازنمی‌گردد (بدون server idempotency → کلید صرفاً قراردادی) |
| `adapters/rubika.py` | Bot API v3؛ ارسال فایل دومرحله‌ای `upload` → `sendMessage{file_inline}`؛ `rnd` تصادفی برای idempotency کلاینت |
| `adapters/telegram_bot.py` | Bot API تلگرام؛ از سرور ایران نیاز به proxy |
| `adapters/telegram_user.py` | MTProto (Telethon)؛ آداپتور ایزوله؛ `flood_sleep_threshold=0` → FloodWait به‌صورت خطا برای مدیریت Queue |
| `adapters/http_base.py` | نقشهٔ خطای مشترک: HTTP 429/5xx → transient؛ timeout «پس از ارسال» → unknown؛ `upload_timeout_s` = timeout مقیاس‌پذیر با حجم فایل |

**نقشهٔ خطا (هر فراخوانی API):**

| موقعیت | کلاس | رفتار |
|---|---|---|
| 400/403/404 (chat نامعتبر، توکن خراب، بلاک) | `permanent` | FAILED — بدون retry |
| 429 / 5xx / قطع اتصال | `transient` | retry با backoff + `retry_after` |
| timeout بعد از ارسال درخواست / پاسخ نامفهوم | `unknown` | **UNKNOWN — بدون retry خودکار**؛ نیازمند reconcile |

---

## ۳) صف ارسال (Transactional Outbox در PostgreSQL)

چرا DB و نه Redis؟ چون «ایجاد درخواست»، «آیتم‌های ارسال» و «آیتم همگام‌سازی
CRM» باید در **یک تراکنش اتمی** ثبت شوند تا نتیجهٔ ارسال هرگز بدون مسئولِ
CRM-sync گم نشود.

چرخهٔ هر آیتم:

```
PENDING ──claim──▶ SENDING ──┬─ ACCEPTED  (API پذیرفت؛ ≠ تحویل قطعی)
                             ├─ FAILED    (خطای قطعی)
                             ├─ UNKNOWN   (مبهم؛ بدون ارسال مجدد خودکار)
                             └─ RETRY → PENDING با backoff (خطای موقت)

SENDING گیرکرده (worker crash) ──reaper──▶ UNKNOWN  (محافظه‌کارانه)
رضایت مشتری لغو شد ────────────reaper──▶ CANCELLED
```

* **Claim**: `FOR UPDATE OF s SKIP LOCKED` → چند worker بدون قفل‌شدگی.
* **Backoff**: `min(cap, base × factor^(n-1)) × (1 + jitter)` و حداقل
  `retry_after + 1s` در صورت اعلام پیام‌رسان.
* **Pacing**: قفل `(مستأجر, کانال)` + `min_interval_s` از پیکربندی
  **همان مستأجر** (fallback: پیش‌فرض سراسری). نرخ یک مستأجر هرگز
  سهمیهٔ دیگری را قفل نمی‌کند.

---

## ۴) طرح داده (migrations/001 + 002)

### 001 — هستهٔ ارسال

| جدول | نقش |
|---|---|
| `messenger_connections` | اتصال‌های ربات/سازمانی هر پلتفرم (توکن Fernet-encrypted) |
| `customer_messenger_contacts` | شناسهٔ مشتری در هر پیام‌رسان (handle رمزنگاری + sha256 برای جست‌وجو) |
| `consent_events` | تاریخچهٔ append-only رضایت/لغو (Start/اجازه/بلوک) |
| `send_requests` (+ `_items`, `_targets`) | یک عملیات ارسال کارشناس؛ `idempotency_key` یکتا |
| `send_target_items` | **قلب صف**: هر فایل × هر مقصد؛ وضعیت سه‌گانه + `ref_code` یکتا برای reconcile |
| `delivery_attempts` | ثبت append-only هر فراخوانی API (latency/خطا/پاسخ پاک‌سازی‌شده) |
| `crm_activity_sync` | صف مستقل همگام‌سازی CRM (`UNIQUE(target_id)` → یک‌بار به‌ازای مقصد) |

### 002 — فاز R&D: چندمستأجری

| جدول/ستون | نقش |
|---|---|
| `tenants` | مستأجران پلتفرم (هر مستأجر = یک سازمان با کانال‌ها و CRM خودش) |
| `tenant_api_keys` | کلیدهای self-service؛ فقط sha256 ذخیره می‌شود (الگوی GitHub PAT) |
| `tenant_crm_configs` | WSDL + حساب سرویس پیام‌گستر **خودِ مستأجر** (Fernet-encrypted) |
| ستون `tenant_id` روی همهٔ جداول داده‌ای | جداسازی منطقی داده‌ها (نه schema-per-tenant)؛ default = مستأجر `system` برای سازگاری کامل استقرارهای تک‌کاربرهٔ قبلی |
| `messenger_connections.config_encrypted` | کل پیکربندی کانال مستأجر به‌صورت JSON رمزنگاری‌شده |
| ایندکس‌های `idx_sti_tenant_due` / `idx_cas_tenant_due` | claim سریع به تفکیک مستأجر |

یکتایی‌های کلیدی در فاز R&D:

* `(tenant_id, platform) WHERE status <> 'DISABLED'` → هر مستأجر حداکثر یک
  اتصال فعال در هر پلتفرم.
* `(tenant_id, platform, handle_hash)` → دو مستأجر می‌توانند مشترکاً یک
  chat_id داشته باشند بدون تداخل — داده‌هایشان کاملاً جداست.

---

## ۵) چندمستأجری (فاز R&D)

جریان کامل: **[`ONBOARDING.md`](ONBOARDING.md)**

```
مدیر پلتفرم:  POST /api/v1/tenants ──────────▶ tenant_id + api_key (یک‌بار)
مستأجر:       PUT  /api/v1/me/connections ───▶ توکن کانال (Fernet) + verify زنده
مستأجر:       PUT  /api/v1/me/crm-config ────▶ WSDL پیام‌گستر خودش + verify
مستأجر:       POST /api/v1/me/contacts ──────▶ مشتریان (scoped)
مستأجر:       POST /api/v1/send-requests ────▶ ارسال (Idempotency-Key sandboxed)
```

* **TenantAdapterRegistry** (`tenancy/adapters.py`): آداپتور از
  پیکربندی رمزگشایی‌شدهٔ مستأگر ساخته و کش می‌شود؛ بازنویسی اتصال →
  `invalidate` → ساخت تازه در claim بعدی. نبود اتصال = `permanent` →
  آیتم FAILED (نه retry بی‌پایان).
* **TenantCrmResolver** (`tenancy/crm.py`): گیت‌وی SOAP مستأجر؛ مستأجرِ
  `system` به CRM سراسری Settings fallback می‌کند (سازگاری رو به عقب).
* **امنیت**: کلید API فقط sha256؛ اعتبارنامه‌ها Fernet با MASTER_KEY؛
  هیچ endpoint مقدار حساس برنمی‌گرداند؛ مقصد مستأجر دیگر از دید این
  مستأجر «یافت‌نشده» است (نشت شناسه بین مستأجران ممکن نیست).

---

## ۶) استقرار و مقیاس

```
uvicorn api (8080)          # نقاط ورود (admin + tenants)
send-worker --multi-tenant  # چند نمونه افقی؛ آداپتورها per-tenant
crm-sync-worker --multi-tenant
reaper                      # worker_lost → UNKNOWN، consent_revoked → CANCELLED
```

حالت legacy (تک‌کاربره، بدون `--multi-tenant`) دقیقاً همان رفتار قبلی را
دارد: آداپتورهای سراسری از Settings، همهٔ ردیف‌ها با tenant_id =
`system`.
