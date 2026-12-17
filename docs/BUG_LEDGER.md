# دفتر باگ — دور ۱۴ (پاسخ به «خودت باید پیدا کنی»)

شکارچی مبتنی بر AST با ۱۵+ الگوی باگ روی کل `src/` + `scripts/` + تأیید دستی
نقاط حیاتی (tenancy، timeoutهای خروجی، مقایسهٔ secret، idempotency).
ممیزی UX زندهٔ دور ۱۳: ۹ باگ تأیید/اصلاح. این دور: **۳۰ یافتهٔ خام →
triage کامل زیر**.

## Fixed (این دور)

| # | الگو | مکان | باگ | اصلاح |
|---|------|------|-----|-------|
| 1 | LOST-TASK | `api/webhooks.py:222` | `create_task` بدون مرجع → GC وسط کار + استثنا برای همیشه بلعیده (پاسخ help بات خاموش می‌شود بی‌هیچ لاگ) | `_spawn_bot_task` + registry + `add_done_callback` لاگ‌گر |
| 2 | LOST-TASK | `api/webhooks.py:231` | همان باگ برای auto-reply بات | همان helper |
| 3 | EXC-LEAK | `api/app.py:385,463,630` | `f"بدنهٔ درخواست نامعتبر: {exc}"` — نشت جزئیات enum/استثنا به کلاینت | پیام نقشه‌شدهٔ فارسی (KeyError→«کلید platform الزامی») + جزئیات فقط در لاگ |
| 4 | TENANCY (تأیید دستی) | `migrations/001_init.sql:78` + `sending/outbox.py:441,447` | `idempotency_key` سراسری UNIQUE و SELECT تکراری بدون فیلتر tenant — قرارداد «پیشوند tenant» فقط عرفِ caller بود؛ هر caller آینده‌ای که جا بیندازد: سوخت‌و‌سوز کلید بین مستأجرها + اوراکل وجود | migration 012: `UNIQUE (tenant_id, idempotency_key)` + SELECT تکراری با `AND tenant_id=$2` + `ON CONFLICT (tenant_id, idempotency_key)` |

## Accepted-with-evidence (پذیرفته با توجیه مستند)

| الگو | تعداد | مکان‌ها | توجیه |
|------|-------|---------|-------|
| EXC-LEAK-DETAIL | 20 | `app.py`/`onboarding.py` | `str(exc)`ها پیام‌های کاری عمدی دامنه‌اند (ValueErrorهای فارسی مثل «display_name الزامی است») — قرارداد خطا و کد پایدار از دور ۱۳ روی همه است؛ جزئیات حساس (500) از همان دور عمومی شده. CRM-upstream در `onboarding.py:369` عمداً برای دیاگ است و متن‌های payamgostar توصیفی‌اند نه حاوی توکن |
| SQL-CONCAT | 1 | `outbox.py:396` | چسباندن **ثابت زمان‌کامپایل** (شاخهٔ enum) — پارامتر `$1` حفظ است؛ مثبت کاذب الگو |
| GATHER-NO-RET-EXC | 3 | `scripts/perf_benchmark.py` | بنچمارک، نه کد production |
| SWALLOW-EXC-PASS | 1 | `scripts/smoke_test.py` | تست، نه production |

## تأیید دستی — سالم (مثبت کاذب بالقوه که بررسی شد)

- timeoutهای خروجی: بله/سفیر (`upload_timeout_s` مقیاس‌پذیر)، تلگرام‌بات
  (`BaseHttpAdapter.connect_timeout_s`)، پیام‌گستر REST/SOAP
  (`timeout_s` + `operation_timeout`) — همه timeout دارند.
- مقایسهٔ secret/token: همه‌جا `secrets.compare_digest` (app.py:103،
  webhooks.py:144،346).
- ON CONFLICT های دیگر outbox (315/359/527/566): از قبل composite با tenant ✓.
- گارد body-size وب‌هوک قبل از خواندن، rate-limit قبل از parse ✓ (دورهای قبل).

## گیت دائمی

`scripts/bug_hunter.py --gate` — مرحلهٔ CI؛ هر الگوی باگِ تازه (خارج از
پذیرفته‌شده‌های بالا) = شکست CI. یافتهٔ جدید باید یا fix شود یا با مدرک
به همین سند اضافه شود.
