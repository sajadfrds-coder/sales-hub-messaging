# Changelog

همهٔ تغییرات قابل‌توجه این پروژه در این فایل ثبت می‌شود.
قالب بر پایهٔ [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) و
نسخه‌بندی [SemVer](https://semver.org/spec/v2.0.0.html).

## [1.0.0] — 2026-12-17

اولین نسخهٔ پایدار. سه دور ممیزی و رفع باگ با تمرکز روی درخواست‌های کاربر
(بله ↔ پیام‌گستر ↔ پیامک) و در پایان، دور حرفه‌ای‌سازی محصول.

### Added — حرفه‌ای‌سازی (دور ۴)

- **CI خودکار** (`.github/workflows/ci.yml`): روی هر push/PR با Python
  3.11 و 3.12 — lint (ruff)، compile، pytest، آزمون عملکردی و runner
  سفارشی؛ merge بدون سبز شدن همهٔ گیت‌ها ممکن نیست.
- **استقرار با Docker**: `Dockerfile` چندمرحله‌ای non-root با HEALTHCHECK
  واقعی (ping دیتابیس؛ خرابی DB = 503) و `docker-compose.yml` کامل
  (postgres + migrate + api + send-worker + crm-sync-worker + reaper با
  ترتیب راه‌اندازی و volume پایدار).
- **دستور `migrate`**: مایگریشن‌ها با جدول tracking (`schema_migrations`)
  — idempotent، مرتب‌شده، هر مایگریشن در یک تراکنش؛ جایگزین حلقهٔ دستی psql.
- **Makefile عملیات**: `make ci | test | lint | migrate | api | send-worker
  | docker-up | docker-logs | help`.
- **CHANGELOG** (همین فایل) و ارتقای نسخه به 1.0.0.

### Fixed — پیام‌گستر: سینک و انتقال سوابق (دور ۳)

- **SYNCED کاذب (بحرانی):** پیام‌گستر خطای منطقی را با HTTP 200 و پاکت
  `{"Success": false, "Message": …}` برمی‌گرداند؛ `create_note` آن را موفق
  می‌شمرد و ردیف صف SYNCED می‌شد درحالی‌که سابقه ثبت نشده بود. حالا رد شدن
  صریح = خطای قطعی `crm_note_rejected` با پیام واقعی سرور → NEEDS_REVIEW.
- **کله‌زنی CRM در انتقال سوابق:** استعلام dedup (find_notes) به ازای هر
  ردیف اجرا می‌شد؛ حالا فقط روی تلاش دوم به بعد (بعد از تلاش مبهم) —
  اولین تلاش marker یکتا دارد و نمی‌تواند تکراری باشد.
- **طوفان NEEDS_REVIEW:** backfill فیلتر `crm_identity_id IS NOT NULL`
  نداشت (ردیف با identity `"None"`)؛ + گارد سابقهٔ خالی +
  `crm-backfill --until-drained` (انتقال کامل بچ‌به‌بچ، سقف امن ۱۰۰ دور).
- **سلامت صف:** `GET /api/v1/crm-sync-queue` حالا `stuck_syncing` و
  `oldest_pending_age_s` می‌دهد — ناهماهنگی قابل مشاهده است، نه مرموز.

### Fixed — اعتبار پیامک (دور ۳)

- **پارت‌سنج و سقف پارت:** متن فارسی ۶۷ کاراکتر/پارت؛ متن بلند تا ۱۴ پارت
  کسر اعتبار می‌شد. کپشن مقصدهای SMS.ir به سقف `SHM_SMSIR__MAX_PARTS`
  (پیش‌فرض ۳) کوتاه می‌شود؛ کد پیگیری هرگز حذف نمی‌شود.
- **بودجهٔ روزانهٔ پیامک:** `SHM_SMSIR__DAILY_SMS_BUDGET` per-tenant؛ پس از
  پرشدن سهمیه، ارسال متوقف و آیتم‌ها در صف می‌مانند (بدون سوزاندن attempt)
  تا ریست شبانه؛ bucket پیامک مستأجر هم مکث می‌کند.
- **برآورد اعتبار پیش از شلیک:** خروجی کمپین (dry-run و واقعی)
  `estimated_sms_credits` دارد.
- لایه‌های ضد-دوبل موجود بازرسی و تأیید شد: idempotency سطح درخواست،
  کوارد گیرندهٔ ۵ثانیه‌ای، UNKNOWN بدون ارسال مجدد (فقط reconcile)،
  لغو رضایت = عدم ارسال، dedup شماره/identity در کمپین.

### Fixed — دورهای ۱ و ۲ (خلاصه)

- Triple-billing ارسال هم‌زمان چند کانال و POST تکراری کلاینت (کوارد
  گیرنده + idempotency پایدار وب‌هوک).
- FloodWait/429: توقف bucket (مستأجر، کانال) به‌جای شلیک مجدد.
- worker کرش‌کرده: reaper دوره‌ای (SENDING بی‌صاحب → UNKNOWN؛ ردیف‌های
  SYNCING صف CRM → PENDING) + heartbeat هنگام آپلود طولانی.
- rate-limit توزیع‌شده با Redis (دیوار زمانی، بدون drift) + پاک‌سازی
  جدول dedup وب‌هوک.
- رضایت/consent: re-check در لحظهٔ ارسال؛ لغو رضایت هرگز ارسال نمی‌شود.
- پرفورمنس: pool و batch تنظیم‌شده، upsert انبوه مخاطبین (unnest)،
  ایندکس‌های صف، httpx با connection pool و http2.
