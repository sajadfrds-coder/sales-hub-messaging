# چک‌لیست عملی POC — کانال‌ها و چندمستأجری

گام‌های تأیید عملی (هر گام با `probe` / API قابل اجرا و قابل مستندسازی است).
علامت [ ] را پس از تأیید تکمیل کنید و «شاهد» (پاسخ/شناسه/اسکرین‌شات) را ثبت کنید.

---

## گام ۰) زیرساخت

- [ ] PostgreSQL 15+ بالا و `psql $SHM_DATABASE__URL -f migrations/001_init.sql` بدون خطا
- [ ] `migrations/002_multitenancy.sql` بدون خطا (جداول `tenants` / `tenant_api_keys` / `tenant_crm_configs` موجود)
- [ ] `SHM_SECURITY__MASTER_KEY` تولید و تنظیم (تولید: `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`)
- [ ] `SHM_API__INTERNAL_TOKEN` تنظیم و `GET /healthz` پاسخ `{"ok": true, "db": true}` می‌دهد

## گام ۱) پذیره‌شده بودن هر کانال (ACCEPTED ≠ تحویل قطعی)

هر کانال: ارسال متن + PDF به مقصد تستی، ثبت زمان پاسخ و `external_message_id`:

```bash
python -m sales_hub_messaging probe --channel bale         --to <chat_id> --text "تست"
python -m sales_hub_messaging probe --channel bale_safir   --to 98912xxxxxxx --file doc.pdf
python -m sales_hub_messaging probe --channel eitaa        --to <eitaa_id> --file doc.pdf
python -m sales_hub_messaging probe --channel rubika       --to <user_guid> --file doc.pdf
python -m sales_hub_messaging probe --channel telegram_bot --to <chat_id> --file doc.pdf   # نیاز proxy
python -m sales_hub_messaging probe --channel telegram_user --to 98912xxxxxxx --file doc.pdf
```

- [ ] Bale معمولی: متن + PDF ۵MB → شاهد: `external_message_id`
- [ ] Bale Business: فایل فقط با file_id → bootstrap خودکار؛ PDF در چت bootstrap باقی نمانده (deleteMessage)
- [ ] Bale Safir: شماره موبایل + PDF؛ ثبت `request_id` (idempotency رسمی)
- [ ] Bale Safir به شمارهٔ «بدون بله» → خطای 17 (permanent، بدون retry)
- [ ] Eitaa: ارسال فقط بعد از اجازه (Start/لینک مستقیم)؛ شناسهٔ پیام بازنمی‌گردد
- [ ] Rubika: upload دومرحله‌ای + sendMessage؛ مقصد غلط → permanent
- [ ] Telegram Bot: بدون proxy از سرور ایران ناموفق؛ با proxy موفق
- [ ] Telegram User: session معتبر؛ PeerFlood/FloodWait به‌صورت خطای قابل retry/skip مدیریت می‌شود

## گام ۲) کلاس‌بندی خطا / tri-state

- [ ] توکن خراب در هر کانال → `permanent` → آیتم FAILED بدون retry (چک `delivery_attempts.outcome='FAILED'`)
- [ ] خطای عمدی 5xx/قطع شبکه → `transient` → retry با backoff؛ `last_retry_after_s` ثبت می‌شود
- [ ] **UNKNOWN**: timeout پس از ارسال (مثلاً با فایل بزرگ و timeout کوچک) → وضعیت UNKNOWN و **هیچ ارسال مجدد خودکار**؛ `ref_code` برای reconcile ثبت شده
- [ ] `reconcile --ref SH-XXXX --to <phone>` کد پیگیری را در چت مقصد پیدا می‌کند (MTProto)

## گام ۳) idempotency

- [ ] دو POST با یک `Idempotency-Key` → پاسخ دوم `created: false` و هیچ آیتم جدیدی در صف نیست
- [ ] سفیر بله: retry با همان `request_id` → پیام تکراری ارسال نمی‌شود
- [ ] هر مقصد فقط یک ردیف `crm_activity_sync` دارد (`UNIQUE(target_id)`)

## گام ۴) CRM — قاعدهٔ طلایی تفکیک

- [ ] ارسال موفق + CRM در دسترس → `SaveBusinessNote` ثبت؛ `crm_note_id` ثبت شده
- [ ] ارسال موفق + CRM قطع → آیتم ارسال همان ACCEPTED می‌ماند؛ صف CRM با backoff retry می‌شود؛ **پیام دوباره ارسال نشد**
- [ ] خطای قطعی SOAP پس از اتمام سقف → `NEEDS_REVIEW` (نه retry بی‌پایان)
- [ ] marker dedup (`SH:{target_id[:8]}`) در Subject → retry SOAP یادداشت تکراری نمی‌سازد

## گام ۵) رضایت و Reaper

- [ ] مقصد بدون رضایت → POST send-requests پاسخ 409 می‌دهد
- [ ] لغو رضایت وسط صف → آیتم‌های PENDING همان مشتری CANCELLED (reaper)
- [ ] kill کردن send-worker وسط ارسال → بعد از `sending_lease_s` آیتم SENDING → UNKNOWN (نه PENDING!)

## گام ۶) چندمستأجری (فاز R&D)

- [ ] `POST /api/v1/tenants` → کلید API فقط یک‌بار نمایش داده شد؛ در DB فقط sha256
- [ ] مستأجر A توکن بله خودش را ثبت کرد → `verified: true` با نام بازو
- [ ] مستأجر B همان chat_id مشترک را در `me/contacts` ثبت کرد → تداخلی با A ندارد
- [ ] ارسال A → پیام از **توکن A** رفت؛ ارسال B → از توکن B (لاگ worker: `tenant adapter built`)
- [ ] مستأگر A سرور پیام‌گستر خودش را ثبت کرد (`me/crm-config`) → سابقهٔ A در CRM خودِ A؛ B در CRM خودِ B
- [ ] مستأجر بدون CRM ثبت‌شده → ارسال موفق؛ صف CRM در NEEDS_REVIEW با پیام روشن
- [ ] مستأجر بدون اتصال کانال → آیتم FAILED با کد `tenant_channel_not_configured` (نه retry)
- [ ] بازنویسی توکن کانال → `invalidate` → ارسال بعدی با توکن جدید
- [ ] مستأجر با کلید لغوشده → 401
- [ ] مقصدِ مستأجر دیگر از دید مستأجر فعلی → 404 (نه 403؛ بدون نشت وجود)
- [ ] دو مستأجر با یک `Idempotency-Key` مشترک → دو درخواست جدا (sandbox با پیشوند tenant_id)

## گام ۷) بهره‌کشی

- [ ] چند send-worker هم‌زمان → بدون دوبل‌ارسال (SKIP LOCKED)
- [ ] pacing per (مستأجر, کانال): ارسال‌های مستأجر A دنبالهٔ B را کند نمی‌کند
- [ ] فایل ۵۰MB با لینک کند → timeout مقیاس‌شده با حجم (نه UNKNOWN کاذب)
- [ ] لاگ‌ها بدون توکن/PII (نمایش `detail` در `delivery_attempts` پاک‌سازی شده)

---

## معیار قبولی نهایی POC

۱. هر کانالِ انتخابی: متن + PDF با زمان و شاهد ثبت‌شده.
۲. tri-state واقعاً سه‌گانه است: FAILED بدون retry / RETRY فقط برای موقت / UNKNOWN بدون ارسال مجدد خودکار.
۳. خطای CRM هرگز ارسال مجدد نمی‌کند.
۴. دو مستأجر مستقل با توکن‌ها و CRMهای خودشان هم‌زمان و بدون تداخل کار می‌کنند.
