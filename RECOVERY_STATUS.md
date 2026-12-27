# وضعیت بازیابی بخش‌های ۶/۷/۸ (v1.13.0→v1.15.0) — پس از بازیافت دوم sandbox

> تاریخ: ۲۰۲۶-۱۲-۲۸ — این سند روی شاخهٔ شواهد ثبت شده تا وضعیت بازیابی
> مستقل از sandbox باقی بماند. پیشینه: بازیافت اول sandbox (۲۰۲۶-۱۲-۲۷)
> کامیت‌های اصلی d082b20/6df7d88/2050d8e را حذف کرد؛ بازیابی کامل در
> sandbox انجام و تأیید شد (۶۰۱ تست)؛ سپس بازیافت «دوم» همان بازیابی را
> هم برد؛ این بار دوباره بازسازی و دوباره تأیید شد (همان ۶۰۱ تست).

## وضعیت نهایی

| مورد | مقدار |
| --- | --- |
| شاخهٔ محلی بازیابی | `recovery/v1.15.0` (از e6ef3c2) |
| کامیت‌های بازیابی | `af59a76` (بخش ۶/v1.13.0) → `5751c94` (بخش ۷/v1.14.0) → `74856be` (بخش ۸/v1.15.0) |
| تست | **۶۰۱ passed + ۲ skipped** (برابر ادعای ۶۰۳ کامیت اصلی 2050d8e) |
| ruff / compile / refactor-guard | پاک / OK / سبز (کپ ۷۰۰ خط حفظ شد) |
| شاخهٔ GitHub | `recovery/v1.15.0` **از قبل ساخته شده** روی v1.4.0 (87e01ba) → push شما fast-forward تمیز است |

## دو شرط سختگیرانهٔ کاربر — برآورده شد

1. **CRM فقط خواندن + BusinessNote تنها نقطهٔ نوشتن**: هیچ متد نوشتنِ
   موجودیت CRM اضافه/تغییر نکرد؛ `enqueue_conversation_reply` و پل بله↔پیامک
   هر دو فقط از `create_send_request` (صف محلی) می‌گذرند و سابقه در
   `crm_activity_sync` (BusinessNote) ثبت می‌شود.
2. **تست ثبت ترتیبی کل زنجیره**: `tests/unit/test_full_conversation_order.py`
   — استارت مشتری ← خوش‌آمد ← پاسخ خودکار ← سؤال مشتری ← پاسخ کارشناس؛
   هر ۵ پیام با identity یکسان، sequence اکیداً صعودی به‌ترتیبِ رخداد،
   و ۵ فراخوانی `save_business_note` به همان ترتیب با متن همان مرحله.

## فایل‌های این شاخه (بازیابی جدید — علاوه بر شواهد بخش ۸ قبلی)

- `migrations/016_scheduling.sql` — بخش ۶ (زمان‌بندی ارسال)
- `migrations/017_inbound_pending.sql` — بخش ۷ (تعلیق ناشناس، retention ۱۴ روز)
- `src/sales_hub_messaging/sending/bridge.py` — بخش ۶ (پل بله↔پیامک)
- `src/sales_hub_messaging/crm_sync/pending.py` — بخش ۷ (تعلیق/backfill/resolve موبایل یکتا)
- `tests/unit/test_part6_recovery.py` — ۱۲ تست
- `tests/unit/test_part7_recovery.py` — ۱۳ تست
- `tests/unit/test_full_conversation_order.py` — تست شرط دوم (۲ تست)

(فایل‌های بخش ۸ — migration 018، link_tokens، conversation_reply،
test_part8، PRODUCT_ARCHITECTURE — از قبل روی همین شاخه بودند و در بازیابی
**verbatim** (بایت‌به‌بایت) برگردانده شدند.)

## فایل‌های «تغییر یافته» در بازیابی (روی شاخهٔ recovery محلی؛ این‌جا فقط فهرست)

- `api/webhooks.py` — منو/تعلیق/حلقه bind موبایل/backfill + `_reply_bot_text`
  و `_send_welcome` از صف پایدار (اصلاح الزامی خوش‌آمدگویی؛ تنها استثنا:
  چت کاملاً ناشناس، سند ۵) + `_bind_start` با توکن مستقل اول
- `sending/outbox.py` — `scheduled_at` + `purpose` (گاردهای purpose-آگاه)
- `sending/outbox_queries.py` — ستون sequence (ساعت منطقی epoch-ms)،
  payload sequence از update_key، claim و consent_active هر دو purpose-آگاه
- `sending/worker.py` — re-check purpose-آگاه + پل پس از شکست قطعی بله
- `crm_sync/worker.py` — CLAIM به‌ترتیب (crm_identity_id, sequence) + تخلیهٔ
  زنجیره‌ای هر identity پشت‌سرهم
- `sending/reaper.py` + `metrics.py` — هرود معلق‌ها + دو متریک نو
- `CHANGELOG.md` (سه ورودی 1.13/1.14/1.15) + `pyproject.toml` (1.15.0) +
  ۵ فایل تست موجود (پین نسخه + سازگاری سیگنچر)

## تکمیل Push (نیازمند احراز هویت — بدون PAT در چت)

sandbox به شبکهٔ GitHub دسترسی دارد (fetch ناشناس کار می‌کند) ولی push
توکن می‌خواهد و توکن محلی با بازیافت sandbox حذف شده است. مسیرها:

1. **پیکربندی احراز هویت در محیط sandbox در جلسهٔ بعدی** (فایل credential
   یا `gh auth` — بدون ارسال هیچ توکنی در چت)؛ سپس:
   ```bash
   cd sales-hub-messaging
   git push -u origin recovery/v1.15.0   # 87e01ba..74856be — fast-forward
   ```
2. سپس Pull Request `recovery/v1.15.0 → main`، تأیید CI، ادغام.
3. در صورت بازیافت سوم sandbox: بازتولید مطابق «گردش کار» زیر.

## گردش کار بازیابی (برای بازتولید در صورت بازیافت سوم)

1. `git fetch origin evidence/part8-2050d8e` و برگرداندن ۵ فایل بخش ۸
   با `git show` (بایت‌دقیق)؛
2. بازسازی بخش ۶/۷ با فایل‌های همین شاخه (بالا) + اعمال تغییرات
   «فایل‌های تغییر یافته» مطابق فهرست بالا؛
3. `sed -i 's/== "1.12.0"/== "1.15.0"/g'` روی دو فایل پین نسخه؛
4. اجرای `pytest tests/ -q` — انتظار: ۶۰۱ passed + ۲ skipped؛ ruff/compile
   پاک.
