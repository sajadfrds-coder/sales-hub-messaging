# Changelog

همهٔ تغییرات قابل‌توجه این پروژه در این فایل ثبت می‌شود.
قالب بر پایهٔ [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) و
نسخه‌بندی [SemVer](https://semver.org/spec/v2.0.0.html).

## [1.4.0] — 2026-12-17

دور ۱۵: **اپگرید سنگین** — پنج لایهٔ تازه روی هستهٔ ثابت‌شدهٔ دورهای ۱–۱۴.

### Added

- **کش TTL+LRU با singleflight** (`src/sales_hub_messaging/ttl_cache.py`):
  TTL per-entry مونوتونیک، LRU eviction، ۸ فراخوان هم‌زمان = یک بار loader؛
  متریک `shm_ttl_cache_ops_total{cache,result}`. سیم‌کشی شده به نمای درخواست
  ارسال (`GET /send-requests/{id}`) برای polling مکرر کلاینت‌ها — کهنگی ≤
  `view_cache_ttl_s` (پیش‌فرض ۲s، خاموش‌شدنی)، invalidate صریح روی confirm،
  404 کش نمی‌شود.
- **Rate limit سطح API per-tenant**: پاسخ **429 قراردادی** (`error.code=
  rate_limited`) + هدر `Retry-After` (از `retry_after` جدید TokenBucket) +
  شمارندهٔ `shm_api_rate_limited_total{tenant}`. مسیرهای مدیریتی عمداً
  محدود نمی‌شوند؛ `api_rate_limit_rps=0` خاموش (سازگاری legacy). پیش‌فرض
  ۵۰ rps / burst ۱۰۰.
- **Explorer مستندات گیت‌شده**: `/openapi.json` + `/docs` (Swagger UI) فقط
  برای مدیر — هدر `X-Internal-Token` یا توکن query برای مرورگر.
- **هدرهای امنیتی پایه** روی همهٔ پاسخ‌ها: `X-Content-Type-Options: nosniff`،
  `Referrer-Policy: no-referrer`، `Cache-Control: no-store`.

### Fixed (کشف‌شده در همین دور)

- **نشت OpenAPI سراسری**: `docs_url=None` فقط UI را می‌بست؛ `/openapi.json`
  پیش‌فرض FastAPI **بدون احراز هویت** نقشهٔ کامل نقاط پایانی را لو می‌داد →
  `openapi_url=None`؛ تنها ارائه‌دهنده حالا روت گیت‌شدهٔ مدیر است.
- **نسخهٔ گزارش‌شدهٔ API کهنه بود**: `_package_version` metadata پکیج نصب‌شده
  را می‌خواند (اینجا: 1.1.0 قدیمی) → حالا pyproject مخزن منبع حقیقت است،
  metadata فقط fallback.
- مجوز اجرای `scripts/backup.sh`/`restore.sh` بازگردانده شد (x-bit).

### Tests

۷ تست جدید دور-۱۵ (مجموع: ۹۸ پاس): واحد کش، 429+Retry-After، خاموشی limiter،
گیت explorer، هدرهای امنیتی، کهنگی کش، سطح اپگرید.

## [1.3.0] — 2026-12-17

دور ۱۴: شکار باگ با شکارچی AST (پاسخ به «خودت باید پیدا کنی») — ۳۰ یافتهٔ خام
در ۱۵+ الگوی باگ روی کل src/ + scripts/؛ triage کامل در
**[`docs/BUG_LEDGER.md`](docs/BUG_LEDGER.md)**.

### Fixed

- **LOST-TASK (۲ نقطه، `api/webhooks.py`)**: پاسخ‌های help/auto-reply بات با
  `create_task` عبارت‌مستقل اجرا می‌شدند — CPython اجازهٔ GC تسکِ درحال‌اجرا را
  می‌دهد و استثنای آن هم برای همیشه بلعیده می‌شد (بدون هیچ لاگ). حالا
  `_spawn_bot_task` + registry + `add_done_callback` لاگ‌گر.
- **نشت استثنا در 422 (۳ نقطهٔ `api/app.py`)**: `f"بدنهٔ درخواست نامعتبر:
  {exc}"` جزئیات enum/استثنا را به کلاینت می‌داد → پیام نقشه‌شدهٔ فارسی
  («کلید platform …») + جزئیات کامل فقط در لاگ با request_id.
- **idempotency بین‌مستأجری نهان (`sending/outbox.py` + migration 012)**:
  constraint سراسری UNIQUE + SELECT تکراری بدون فیلتر tenant — قرارداد
  «پیشوند tenant» فقط عرفِ caller بود؛ حالا مکانیکی:
  `UNIQUE (tenant_id, idempotency_key)` + `ON CONFLICT (tenant_id, …)` +
  SELECT تکراری با `AND tenant_id=$2`.

### Added

- **گیت دائمی شکارچی باگ**: `scripts/bug_hunter.py --gate` (۱۵+ الگو؛ هر
  یافتهٔ تازه = شکست CI؛ پذیرفته‌ها با مدرک در BUG_LEDGER.md) + مرحلهٔ CI.
- `docs/BUG_LEDGER.md` — triage کامل: Fixed / Accepted-with-evidence /
  مثبت‌کاذب‌های بررسی‌شده (timeout خروجی بله/سفیر/پیام‌گستر ✓،
  compare_digest همه‌جا ✓، guards وب‌هوک ✓).
- ۵ تست جدید دور-۱۴ (مجموع: ۹۱ پاس).

### Verified-sound (ممیزی دستی، بدون تغییر)

timeoutهای خروجی، مقایسهٔ secret با compare_digest، گارد body-size وب‌هوک،
ON CONFLICTهای مرکب دیگر outbox. نسخه: 1.2.0 → 1.3.0.

## [1.2.0] — 2026-12-17

دور ۱۳: قرارداد خطای یکپارچه — پاسخ به ممیزی UX («UI/UX ضعیف است»؛ یافته‌های
تأییدشدهٔ زنده: ۹ باگ بحرانی، همه اصلاح شد؛ ممیزی زندهٔ مجدد: صفر یافته).

### Fixed — UX API (دور ۱۳)

- **قرارداد خطای یکپارچه**: همهٔ خطاها یک شکل دارند
  `{ok, error:{code,message,fields?}, detail, request_id}` — کلاینت روی
  `error.code` شاخه می‌زند (not_found/unauthorized/validation_error/rate_limited/
  unavailable/…). کلید legacy `detail` حفظ شد → کلاینت‌های فعلی نمی‌شکنند.
- **404/405 انگلیسی پیش‌فرض Starlette** («Not Found»/«Method Not Allowed») →
  پیام فارسی استاندارد با کد پایدار.
- **422 شکل پیش‌فرض FastAPI** (انگلیسی) → `validation_error` با
  `error.fields[]` (field/location/issue) — بدون نشت مقدار خام ورودی.
- **500 دیگر متن استثنای داخلی را نشان نمی‌دهد**: پیام عمومی + traceback کامل
  با `request_id` در لاگ.
- **`request_id` در بدنهٔ خطا** (قبل فقط هدر بود) — ردیابی سمت کلاینت ممکن.
- **`Retry-After` روی 429 وب‌هوک (1s) و هر پنج نقطهٔ 503 (30/60s)**.
- **429 وب‌هوک قرارداد دوم (`{"ok":false,"error":"rate_limited"}`) را از دست
  داد** → همان قرارداد یکپارچه؛ دو قرارداد خطای متناقض در یک API حذف شد.

### Added

- **گیت دائمی ممیزی UX**: `scripts/api_ux_audit.py` (HTTP واقعی روی
  TestClient+pool فیک؛ exit=1 روی هر رگرسیون قرارداد) + مرحلهٔ CI.
- README: بخش «قرارداد خطای API» با نمونهٔ بدنه و فهرست کدها.
- ۴ تست جدید دور-۱۳ (قرارداد خطا، Retry-After، گیت ممیزی، نسخهٔ semver).
- تست نسخهٔ دور-۱۱ از pin شکننده به الگوی semver مقاوم شد.

نکته: مخزن UI وب ندارد (backend API + workers)؛ سطح‌های UX این محصول =
بدنهٔ خطا/هدرها و پاسخ بات است. اگر لیست ۱۵۴ موردی ارجاعی دارد، برای
اقدام موردی ارسال شود؛ ممیزی مستقل ما یافته‌های بالا را با شواهد HTTP
تأیید و اصلاح کرد. نسخه: 1.1.0 → 1.2.0.

## [1.1.0] — 2026-12-17

دور فوق‌سنگین: observability عملیاتی + پشتیبان‌گیری DR + حاکمیت مخزن.

### Added — Observability (دور ۱۲)

- **لاگ JSON ساخت‌یافته**: `SHM_LOG_JSON=1` → هر خط یک JSON (UTC، سطح،
  logger، msg، فیلدهای extra، traceback) — Loki/ELK-friendly؛ پیش‌فرض همان
  متن قبلی (صفر ریسک). `SHM_LOG_LEVEL` سطح را کنترل می‌کند.
- **Correlation ID**: middleware خالص ASGI — `X-Request-ID` ورودی پذیرفته وگرنه
  تولید؛ در پاسخ echo و در همهٔ لاگ‌های همان درخواست ظاهر می‌شود.
- **`/readyz`**: آماده‌بندی (DB ping + storage قابل‌نوشتن) با جزئیات اجزا و
  عمق صف گزارشی؛ 503 = جزء بحرانی ناسالم (برای k8s/NLB probe و runbook).
- **متریک‌های جدید**: `shm_send_errors_total{channel,error_class}` (taxonomy
  خرابی ارسال)، `shm_sms_budget_blocked_total{tenant}` (مسدودی بودجهٔ پیامک)،
  `shm_api_request_duration_seconds{method,path,status}` (تأخیر API؛ مسیرهای
  ناشناخته تحت `unmatched` تا مهاجم نتواند کاردینالیتی را منفجر کند)،
  `shm_reaper_sweep_total{action}` (اقدامات جاروی صف).
- نسخهٔ API از پکیج نصب‌شده خوانده می‌شود (`importlib.metadata`) — دیگر از
  pyproject جدا نمی‌ماند.

### Added — عملیات و DR (دور ۱۲)

- `scripts/backup.sh` (pg_dump سفارشی + tar storage + نگهداری چرخشی
  `RETENTION_DAYS`) و `scripts/restore.sh` (تأیید دو مرحله‌ای + migrate
  خودکار پس از بازیابی) + `make backup` / `make restore`.
- **docs/RUNBOOK.md**: نقشهٔ سرویس‌ها، پنج سناریوی خرابی با دستور تشخیص
  واقعی، DR گام‌به‌گام، چرخش کلیدها، فهرست سری‌های Prometheus.

### Added — حاکمیت مخزن (دور ۱۲)

- `dependabot.yml` (pip/actions/docker هفتگی)، قالب PR با چک‌لیست گیت‌ها،
  `CODEOWNERS`، `.pre-commit-config.yaml` (همان گیت‌های CI روی ماشین توسعه).
- CI: job امنیتی `pip-audit` (اول non-blocking) + تریگر `workflow_call`؛
  **release.yml**: پوش تگ `v*` → گیت‌ها + build/push ایمیج نسخه‌دار روی GHCR.
- `.env.example`: مستندسازی `SHM_LOG_JSON` و `SHM_LOG_LEVEL`.
- نسخه: 1.0.0 → 1.1.0.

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
