# شواهد بخش ۸ — وضعیت مخزن محلی (commit 2050d8e)

> این شاخه فقط برای راستی‌آزمایی مستقل است: فایل‌های کلیدی بخش ۸ از
> مخزن محلی این‌جا کپی شده‌اند تا روی GitHub قابل بررسی باشند.
> منبع معتبر = کامیت محلی زیر؛ این شاخه جایگزین آن نیست.

## وضعیت مخزن

| مورد | مقدار |
| --- | --- |
| HEAD محلی | `2050d8ed7998826ae854286e26304f89ca88d50c` (بخش ۸، v1.15.0) |
| درخت (tree) همان کامیت | `0aa5d62b02996dbbf37642637ea5f821d25b5607` |
| main روی GitHub | `87e01ba3a9f6851f176e37b3ccd01bb2872d863a` (v1.4.0) |
| کامیت‌های منتظر push | ۱۴ عدد (v1.5.0 → v1.15.0؛ دور ۱۶ تا بخش ۸) |
| تست روی همان کامیت | ۶۰۵ passed، ruff پاک، compile OK (۲۰۲۶-۱۲-۲۷) |

## فایل‌های این شاخه (وضعیت دقیق 2050d8e)

- `migrations/018_roadmap_part8.sql` — جدول `customer_link_tokens` +
  ستون `purpose` (CONVERSATION_REPLY / MARKETING_CAMPAIGN) +
  ستون `sequence` در `crm_activity_sync`
- `PRODUCT_ARCHITECTURE.md` — سند معماری محصول (فاز صفر سند نقشه‌راه)
- `src/sales_hub_messaging/sending/conversation_reply.py` — دروازهٔ
  «صف پایدار» پاسخ مکالمه (۱۱.۳)
- `src/sales_hub_messaging/crm_sync/link_tokens.py` — توکن لینک
  اختصاصی مستقل از کمپین (۵.۱)؛ idempotent، یک‌بارمصرف، TTL ۳۰ روز
- `tests/unit/test_part8.py` — ۷ تست بخش ۸

## یافتهٔ راستی‌آزمایی (صادقانه)

- ✅ `/help`، پاسخ خودکار و پاسخ دکمهٔ منو از `enqueue_conversation_reply`
  (صف پایدار، purpose=CONVERSATION_REPLY) عبور می‌کنند.
- ⚠️ **پیام Welcome هنوز از مسیر adapter مستقیم می‌رود**
  (`_send_welcome` با idempotency-key پایدار)، نه از صف پایدار —
  مغایرت با ادعای پیام کامیت «welcome/help/auto/menu از send_target_items
  استاندارد». جزئیات در webhooks.py مخزن محلی.

## انتقال نهایی main (نیازمند PAT با scope repo)

```bash
cd sales-hub-messaging
git push origin main   # 14 commit، fast-forward از 87e01ba
```
