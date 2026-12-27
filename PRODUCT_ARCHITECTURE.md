# معماری محصول — Sales Hub Messaging

> فاز صفرِ سند نقشه‌راه («تثبیت محدوده و معماری؛ تهیه PRODUCT_ARCHITECTURE.md»).
> تاریخ: ۲۷ دسامبر ۲۰۲۶ — v1.15.0 — بر پایهٔ `Sales_Hub_Messaging_نقشه_راه_معماری.docx`.

## ۱) تعریف محصول

Sales Hub Messaging نرم‌افزاری مستقل برای اتصال ربات بله به CRM پیام‌گستر
است که بدون تغییر در ساختار CRM، اطلاعات مشتری را از آن می‌خواند و تمام
مکالمات ورودی و خروجی (ربات و کارشناسان) را پس از دریافت/ارسال موفق،
به‌صورت خودکار و قابل ردیابی در سوابق پروندهٔ همان مشتری (BusinessNote)
ثبت می‌کند.

## ۲) شش تصمیم معماری (وضعیت اجرا)

| تصمیم | وضعیت در مخزن |
| --- | --- |
| CRM فقط خواندن اشخاص + ایجاد BusinessNote | ✅ `crm/payamgostar_rest.py` + گیت‌وی — هیچ متد نوشتنِ موجودیت دیگر وجود ندارد |
| منبع حقیقت مکالمه = PostgreSQL در Gateway | ✅ `conversations` + `conversation_messages` (migrations 013–015) |
| یک BusinessNote مجزا برای هر پیام | ✅ `crm_activity_sync` + `render_note` (هر ردیف = یک Note با marker یکتا) |
| Webhook + Inbox + Outbox + دو Worker | ✅ webhook → صف‌ها → `SendWorker` + `CrmSyncWorker` + `reaper` |
| پیام‌رسان نسخه اول = بله | ✅ `sync_channels=bale` (پیش‌فرض config) |
| شناسایی: لینک اختصاصی / موبایل / اتصال دستی | ✅ بخش ۷+۸: توکن مستقل `customer_link_tokens` + resolve-by-phone + تعلیق ناشناس |

## ۳) مرز خواندن/نوشتن CRM (Read-only CRM + Write-only History)

- **قرارداد خواندن** (`CrmReadConnector`): `find_persons` / `get_person` /
  `find_notes_for_identity` — فقط خواندن.
- **قرارداد نوشتن** (`CrmHistoryWriter`): `save_business_note` — تنها مرز
  نوشتن؛ فقط BusinessNote.
- هیچ متد `update_person`/`delete_*`/`update_opportunity` در قرارداد
  کاربردی وجود ندارد؛ مجوز حساب API هم باید همین مرز را اعمال کند (سند ۴.۳).

## ۴) شناسایی مشتری (chat_id ↔ IdentityId) — سه روش

1. **لینک اختصاصی** (۵.۱): جدول مستقل `customer_link_tokens` (migration 018)
   — `issue_link_token` (idempotent، TTL ۳۰ روز) / `resolve_link_token`
   (یک‌بارمصرف، hash-lookup). fallback کمپین (`send_target_items.ref_code`)
   برای سازگاری با SMSهای قبلی می‌ماند.
2. **شماره موبایل** (۵.۲): `from.phone_number` Update بله → resolve از
   `crm_contacts`؛ فقط هویت یکتا (مبهم = ناشناخته — قاعدهٔ قطعی تطبیق).
3. **ناشناس + تعلیق** (۵.۳): پیام بدون bind در `inbound_pending` معلق
   (retention ۱۴ روز)؛ بعد از bind → backfill به سابقه + ترد (بخش ۷).

## ۵) جریان پیام (۸ سند)

- **ورودی**: Webhook → dedup (`inbound_update_log`) → ثبت ترد/صف معلق →
  `enqueue_inbound_activity` (idempotency `inbound:{tenant}:{platform}:{key}`)
  → 200. CRM فقط در `CrmSyncWorker`.
- **خروجی ربات/کارشناس** (۱۱.۳): `enqueue_conversation_reply` →
  `send_requests(purpose=CONVERSATION_REPLY)` + `send_target_items` →
  `SendWorker` → `finalize_item` → سابقه CRM + ترد. fallback adapter
  مستقیم فقط برای مخاطب ناشناس (پاسخ عملی نباید بلاک شود).
- **کمپین**: همان مسیر با `purpose=MARKETING_CAMPAIGN` + گاردهای کامل
  verify/GRANTED (۱۱.۲ — تفکیک سیاست رضایت).

## ۶) موتور سینک (۱۰ سند)

- وضعیت‌ها: PENDING → SYNCING → SYNCED / NEEDS_REVIEW؛ retry با backoff
  تا `max_attempts`؛ قطعی → NEEDS_REVIEW.
- **Dedup با marker** (۱۰.۴): `idempotency_key` در متن Note + probe
  find_notes روی تلاش دوم به بعد.
- **ترتیب مکالمه** (۱۰.۵): claim به‌ترتیب `(crm_identity_id, sequence)`
  — ردیف‌های یک مشتری هم‌ترتیب ثبت می‌شوند؛ مشتری‌های متفاوت موازی.
- **صدمه‌ناپذیری**: قطع CRM → ردیف‌ها PENDING می‌مانند؛ بازگشت → تخلیه؛
  خطای ارسال هرگز به صف سینک برنمی‌گردد (FR-036).

## ۷) جداول کلیدی (۷ سند)

`customer_messenger_contacts` (اتصال chat↔هویت) · `customer_link_tokens`
(۰۱۸) · `conversations`/`conversation_messages` (۰۱۳–۰۱۵) ·
`inbound_pending` (۰۱۷) · `send_requests`(+purpose ۰۱۸)/`send_target_items`
(Outbox) · `crm_activity_sync`(+sequence ۰۱۸) · `delivery_attempts`.

## ۸) وضعیت فازهای هشت‌گانه سند

| فاز | وضعیت |
| --- | --- |
| ۰ تثبیت معماری | ✅ همین سند |
| ۱ کانکتور CRM | ✅ REST/SOAP + wizard آزمون (auth/person/note) |
| ۲ شناسایی مشتری | ✅ سه روش بالا + قاعدهٔ قطعی تطبیق |
| ۳ دریافت پایدار | ✅ dedup Update/Message + زمان رخداد |
| ۴ ارسال پاسخ‌ها | ✅ مسیر مشترک + purpose (بخش ۸) |
| ۵ CRM Sync کامل | ✅ retry/dedup/ترتیب (بخش ۸) |
| ۶ پنل عملیاتی | ✅ API وضعیت صف‌ها/متریک/اتصال دستی |
| ۷ پایلوت | 🔶 نیازمند نصب واقعی مشتری (نصب‌پذیر: Docker/Wizard) |

## ۹) محدودهٔ نسخه اول

بله + یک اتصال پیام‌گستر + پیام متنی/رسانه + شناسایی + سابقه + صف پایدار
+ پنل. خارج از محدوده: ایتا/روبیکا/تلگرام، کمپین انبوه به‌عنوان محصول
جدا، SaaS چندمستأجری (زیرساخت آماده ولی عرضه نه)، LLM، CRM مستقل.

## ۱۰) اصول غیرقابل‌تغییر

1. پیام‌گستر منبع حقیقت اطلاعات مشتری؛ تنها نوشتن مجاز = BusinessNote.
2. هیچ اتصال مبهمی بین کاربر بله و پرونده (قاعدهٔ قطعی تطبیق).
3. هیچ پیام ورودی گم نمی‌شود (تعلیق + backfill)؛ هیچ سابقهٔ خروجیِ
   ارسال‌نشده ساخته نمی‌شود.
4. Webhook هرگز مستقیماً CRM را صدا نمی‌زند؛ 200 فقط بعد از ثبت محلی.
5. وضعیت ارسال و وضعیت سینک هرگز در یک فیلد ادغام نمی‌شوند.
