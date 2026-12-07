# بررسی کامل API بله — سه لاین (Bot معمولی / Business / سفیر)

جمع‌بندی صفر تا صد مستندات رسمی [docs.bale.ai](https://docs.bale.ai) برای
انتخاب لاین درست هر سناریو؛ مبنای پیاده‌سازی `adapters/bale.py` و
`adapters/bale_safir.py`.

---

## ۱) مقایسهٔ سه لاین

| ویژگی | Bot API (معمولی) | Business API | سفیر (Safir) |
|---|---|---|---|
| Base URL | `tapi.bale.ai/bot{TOKEN}/{method}` | `tapi.bale.ai/business/bot{TOKEN}/{method}` | `safir.bale.ai/api/v3/...` |
| احراز هویت | توکن در مسیر | توکن در مسیر (سهمیهٔ مستقل کسب‌وکار) | هدر `api-access-key` |
| شناسهٔ گیرنده | `chat_id` | `chat_id` فقط چت خصوصی | **`phone_number`** (فرمت `98xxxxxxxxxx` دقیقاً ۱۰ رقم) |
| ارسال متن | `sendMessage` | `sendMessage` | `send_message` |
| ارسال فایل | multipart (تا ۵۰MB) / URL (۲۰MB غیرعکس) / `file_id` | **فقط `file_id`** | `upload_file` تا ۵۰۰MB → `file_id` → `send_message` |
| idempotency سمت سرور | ❌ | ❌ | ⭐ **`request_id` رسمی** (تکرار همان کلید = پیام تکراری نمی‌فرستد) |
| محدودیت نرخ | تعاملی (وابسته به تعامل کاربران با بات) | سهمیهٔ مستقل کسب‌وکار (پولی) | سهمیهٔ سازمانی سفیر |
| سقف متن | ۱ تا ۴۰۹۶ کاراکتر | مشابه | مشابه |
| دریافت رویداد | `getUpdates` / webhook | — (فقط ارسال) | — |

## ۲) نکات پیاده‌سازی‌شده در این پکیج

### Bot معمولی + Business (یک آداپتور)

* `SHM_BALE__BUSINESS_MODE=true` → لاین business برای اطلاع‌رسانی/انبوه.
* محدودیت مستند Business: متدهای ارسال فایل «فقط `file_id`» می‌پذیرند
  (نه multipart و نه URL).
* راه‌حل خودکار: فایل یک‌بار از **لاین معمولی** به
  `SHM_BALE__UPLOAD_CHAT_ID` (چت خصوصی خودتان) ارسال می‌شود، `file_id`
  برداشته و کش می‌شود (LRU با سقف مشخص)، سپس ارسال واقعی با همان
  `file_id` از لاین business انجام می‌شود.
* **حریم خصوصی**: پیام bootstrap بلافاصله با `deleteMessage`
  (best-effort) از چت خودتان پاک می‌شود تا PDF مشتری ماندگار نشود.
* کش `file_id` کلیدش `(مسیر, حجم, mtime)` است و LRU با سقف ۱۲۸ است
  (رفع نشت حافظهٔ worker در کارکرد طولانی).

### نقشهٔ خطا

| خطا | کلاس | سیاست |
|---|---|---|
| HTTP 429 (+ `parameters.retry_after`) | transient | retry پس از `retry_after` |
| `error_code >= 500` (InternalServer...) | transient | retry با backoff |
| سایر (chat نامعتبر، بات بلاک، توکن خراب) | permanent | FAILED بدون retry |
| timeout پس از ارسال درخواست | unknown | **UNKNOWN — بدون ارسال مجدد** |

### سفیر بله (Safir) — مسیر پیشنهادی CRM

* ارسال مستقیم **با شماره موبایل مشتری** — بدون نیاز به Start کردن بات؛
  مناسب ارسال نتیجه‌محور از CRM.
* `request_id` (همان `idempotency_key` آیتم صف) → retryهای صف **هرگز
  پیام دوبل نمی‌فرستند** (تنها idempotency رسمی بین همهٔ کانال‌ها).
* آپلود فایل تا **۵۰۰MB**؛ ارسال مجدد با `file_id` بدون محدودیت حجم.
* خطاهای معنادار:
  * `error_code 17` (NotBaleUser) → مشتری بله ندارد → permanent
  * `error_code 20` (PaymentRequired) → اعتبار سازمان تمام شده → permanent
  * `error_code 21` → سقف دفترچه مخاطبین سازمان → permanent
  * `error_code 8` (InvalidPhone) → شماره نامعتبر → permanent
  * `error_code 2` (internal) / `3` (rate limit) → transient
* اعتبارسنجی محلی pre-flight: شماره باید با `98` شروع و دقیقاً ۱۰ رقم باشد.

## ۳) انتخاب لاین (راهنمای تصمیم)

| سناریو | لاین |
|---|---|
| کاربر بات را Start کرده؛ گفت‌وگوی تعاملی | Bot معمولی |
| اطلاع‌رسانی/انبوه با سهمیهٔ مستقل (پولی) | Business |
| ارسال از CRM با شماره موبایل، بدون نیاز به Start؛ idempotency رسمی | **سفیر** ⭐ |

> ارسال از «حساب شخصی بله» API عمومی ندارد و در سیاست این پروژه ممنوع
> است؛ برای ارسال شخصی‌مانند در تلگرام، آداپتور ایزولهٔ MTProto وجود دارد.
