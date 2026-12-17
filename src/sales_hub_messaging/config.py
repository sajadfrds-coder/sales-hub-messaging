"""پیکربندی متمرکز — همهٔ مقادیر از محیط/`.env` با پیشوند ``SHM_`` خوانده می‌شوند.

الگوی نام‌گذاری متغیرها: ``SHM_<بخش>__<فیلد>``  (مثال: ``SHM_BALE__TOKEN``)
"""

from __future__ import annotations

from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class DatabaseSettings(BaseModel):
    url: str = "postgresql://sales_hub:sales_hub@localhost:5432/sales_hub"
    # ⭐ پرفورمنس: اندازهٔ pool قبلاً hardcode 2/10 بود و چند فرایند (api +
    # send-worker + crm-sync + reaper) با هم Postgres را اشباع می‌کردند. حالا
    # از محیط قابل تنظیم است؛ max_size=20 به 20 ارسال هم‌زمان اجازه می‌دهد.
    pool_min: int = 2
    pool_max: int = 20
    command_timeout: float = 30.0
    max_inactive_conn_lifetime: float = 300.0


class SecuritySettings(BaseModel):
    """کلید Fernet برای رمزنگاری ستون‌های *_encrypted (توکن و handle).

    در استقرار واقعی این کلید در Secret Manager/فایل محافظت‌شده نگه داشته
    می‌شود و از DB جدا است (FR-017).
    """

    master_key: str = ""


class StorageSettings(BaseModel):
    root: str = "/srv/sales-hub/storage"


class _StartLinkMixin(BaseModel):
    """پشتیبانی لینک استارت ربات — حل مشکل کلد-استارت (FR-040).

    اگر مخاطب هنوز ربات را استارت نکرده باشد (``started_at IS NULL``)،
    SendWorker لینک استارت همان کانال را به متن پیام الصاق می‌کند تا گیرنده
    با یک کلیک، گفتگو با ربات را شروع کند و ارسال‌های بعدی (شامل فایل)
    ممکن شود.
    """

    bot_username: str = ""  # مثال: MySalesBot (بدون @) — برای ساخت لینک استارت


class BaleSettings(_StartLinkMixin):
    token: str = ""
    # مسیر business برای اطلاع‌رسانی به کاربرانی که قبلاً بازو را start کرده‌اند:
    # https://tapi.bale.ai/business/bot{TOKEN}  (سهمیهٔ مستقل — docs.bale.ai)
    business_mode: bool = False
    base_url: str = "https://tapi.bale.ai"
    proxy: str | None = None
    min_interval_s: float = 1.1
    max_document_mb: int = 50  # طبق مستند رسمی sendDocument بله
    # ⚠️ محدودیت مستند Business API: متدهای ارسال فایل «فقط file_id» را می‌پذیرند
    # (نه multipart و نه URL). برای همین در حالت business، فایل یک‌بار با لاین معمولی
    # به این چت ارسال و file_id آن برای ارسال‌های بعدی کش می‌شود:
    upload_chat_id: str = ""  # chat_id خصوصی برای bootstrap شدن file_id


class BaleSafirSettings(_StartLinkMixin):
    """سرویس سفیر بله — ارسال سازمانی با شماره موبایل (docs.bale.ai/safir).

    * احراز هویت: هدر ``api-access-key`` (از پنل کسب‌وکار بله بعد از ساخت «سفیر»)
    * ``bot_id``: شناسهٔ عددی بازوی ارسال‌کننده
    * idempotency رسمی: ``request_id`` — تکرار همان کلید، پیام تکراری نمی‌فرستد
    * آپلود فایل تا ۵۰۰MB؛ ارسال مجدد با file_id بدون محدودیت
    """

    access_key: str = ""
    bot_id: int = 0
    base_url: str = "https://safir.bale.ai"
    proxy: str | None = None
    min_interval_s: float = 1.0
    max_document_mb: int = 500  # سقف مستند upload_file سفیر


class EitaaSettings(_StartLinkMixin):
    token: str = ""
    base_url: str = "https://eitaayar.ir/api"
    proxy: str | None = None
    min_interval_s: float = 1.0
    max_document_mb: int = 30  # عدد قطعی نیست؛ در POC تأیید شود


class RubikaSettings(_StartLinkMixin):
    token: str = ""
    base_url: str = "https://botapi.rubika.ir/v3"
    proxy: str | None = None
    min_interval_s: float = 1.0
    max_document_mb: int = 50  # عدد قطعی نیست؛ در POC تأیید شود


class TelegramBotSettings(_StartLinkMixin):
    token: str = ""
    base_url: str = "https://api.telegram.org"
    # api.telegram.org از شبکهٔ ایران فیلتر است؛ بدون proxy کار نمی‌کند.
    proxy: str | None = None
    min_interval_s: float = 1.0
    max_document_mb: int = 50  # سقف Bot API (نسخهٔ محلی: 2000MB)


class TelegramUserSettings(BaseModel):
    """MTProto (حساب شخصی) — فقط با تأیید سیاست سازمان و آداپتور ایزوله."""

    api_id: int = 0
    api_hash: str = ""
    session_string: str = ""
    # فرمت‌های قابل قبول: socks5://host:port یا http://host:port
    proxy: str | None = None
    min_interval_s: float = 3.0
    max_document_mb: int = 2000
    flood_sleep_threshold_s: int = 0  # 0 یعنی FloodWait را به‌صورت خطا برگردان تا Queue مدیریت کند


class WorkerSettings(BaseModel):
    # ⭐ پرفورمنس: batch_size قبلاً 10 بود → gather fan-out پایین. 50 با SKIP
    # LOCKED ایمن است و pacing/سمافور همزمانی واقعی را محدود می‌کند.
    batch_size: int = 50
    poll_interval_s: float = 2.0
    max_attempts: int = 5
    backoff_base_s: float = 30.0
    backoff_factor: float = 2.0
    backoff_cap_s: float = 900.0
    jitter: float = 0.2
    sending_lease_s: int = 300  # اگر SENDING بیشتر از این طول بکشد → UNKNOWN


class CrmSettings(BaseModel):
    """اتصال به پیام‌گستر (REST در اولویت + SOAP پشبان) با سینک «سابقهٔ بله».

    base_url: ریشهٔ سرور پیام‌گستر شما؛ مثال:
        https://crm.mycompany.ir یا https://mycompany.payamgostar.com
    احراز هویت: POST /api/v1/auth (یا /api/v2/auth/login) با همان
    username/password ورود به CRM → access_token (Bearer).

    verify_ssl: سرورهای on-premise پیام‌گستر گاهی گواهی self-signed دارند؛
    در آن حالت false کنید (بهتر: گواهی را در سیستم نصب کنید).

    person_type_key: مقدار TypeKey سرویس person/find (پیش‌فرض «person»).

    ⭐ سینک «سابقهٔ مکالمهٔ بله» در پروندهٔ مشتری (خواستهٔ کاربر: سنگین‌ترین
    آپدیتِ «بله ↔ پیام‌گستر» — انتقال سوابق/ایجاد سابقه):

    write_back_enabled: ثبت BusinessNote در پروندهٔ مشتری فعال است (پیش‌فرض
        True). False = حالت فقط‌خواندنی قبلی (صف CRM ساخته می‌شود اما worker
        چیزی در پیام‌گستر نمی‌نویسد).

    sync_channels: کانال‌هایی که سابقه‌شان در پیام‌گستر ثبت می‌شود — «فقط و
        فقط بله» (پیش‌فرض ``bale``). برای افزودن خانوادهٔ بله، ``bale_safir``
        را هم بنویسید: ``SHM_CRM__SYNC_CHANNELS=bale,bale_safir``. سایر
        کانال‌ها (ایتا/روبیکا/تلگرام/SMS) هرگز سینک نمی‌شوند حتی اگر اینجا
        نوشته شوند (گاردِ خانوادهٔ بله در کد).

    sync_inbound_enabled: پیام‌های «دریافتی» مشتری در بله هم سابقه شوند
        (پیش‌فرض True). خروجی‌ها همیشه سابقه می‌شوند.

    wsdl_url / api_mode / note_endpoint / crm_object_type_code: مسیر ثبت
        یادداشت. REST اول امتحان می‌شود (note/create یا businessnote/create —
        خودکار تشخیص داده می‌شود)؛ نصب‌های قدیمی‌ای که REST note ندارند با
        SOAP (IBusinessNote.svc) ثبت می‌کنند — zeep باید نصب باشد
        (extra ``crm``).
    """

    base_url: str = ""
    username: str = ""
    password: str = ""
    verify_ssl: bool = True
    person_type_key: str = "person"
    timeout_s: float = 30.0
    # ---- write (سابقهٔ بله در پروندهٔ مشتری) ----
    write_back_enabled: bool = True
    sync_channels: str = "bale"  # «فقط و فقط بله»
    sync_inbound_enabled: bool = True
    wsdl_url: str = ""
    api_mode: str = "auto"  # auto | rest | soap
    note_endpoint: str = ""
    crm_object_type_code: str = ""


class SmsIrSettings(_StartLinkMixin):
    """پیامک واقعی (GSM) از پنل SMS.ir شرکت IPeCompany — github.com/IPeCompany.

    * احراز هویت: هدر ``X-API-KEY`` (کلید API از پنل: تنظیمات > توسعه‌دهندگان).
    * ارسال: ``POST /v1/send/bulk/`` با ``{lineNumber, MessageText, Mobiles}``
      (مطابق پکیج رسمی SmsPanelV2.Python).
    * شماره‌ها به فرمت ``09XXXXXXXXX`` نرمال می‌شوند.
    * ⚠️ پیامک واقعی پیوست فایل ندارد؛ کمپین با smsir فقط-متن است (متن می‌تواند
      لینک استارت ربات را داشته باشد — فایل بعد از استارت در بله ارسال می‌شود).
    * ``bot_username``: ربات بله‌ی همان مستأجر برای ساخت لینک استارت در متن.
    """

    api_key: str = ""
    line_number: int = 0
    base_url: str = "https://api.sms.ir"
    proxy: str | None = None
    min_interval_s: float = 1.0
    # ⭐ کنترل اعتبار (آپدیت سنگین سوم — «اعتبار زیاد مصرف می‌شود»):
    # max_parts: سقف پارتِ هر پیامک. متن فارسی ۶۷ کاراکتر/پارت است؛ متن
    # طولانی بی‌سقف تا ۱۴ پارت = ۱۴ برابر کسر اعتبار می‌شد. کپشن پیش از
    # درج در صف به همین سقف کوتاه می‌شود (کد پیگیری هرگز حذف نمی‌شود).
    # 0 = بدون سقف (توصیه نمی‌شود).
    max_parts: int = 3
    # daily_sms_budget: سهمیهٔ روزانهٔ پیامک به ازای هر مستأجر (تعداد آیتم).
    # پس از پرشدن، worker ارسال پیامک را با retry موقت متوقف می‌کند تا ریست
    # سهمیه؛ بدون آن یک کمپین بزرگ کل اعتبار پنل را یک‌شبه می‌سوزاند.
    # 0 = بدون سهمیه.
    daily_sms_budget: int = 0


class ApiSettings(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8080
    internal_token: str = ""  # هدر X-Internal-Token برای API داخلی
    # آدرس عمومی این سرویس (HTTPS) برای ساخت URL وب‌هوک استارت ربات — مثال:
    # https://shm.mycompany.ir  (خالی = URL وب‌هوک ساخته می‌شود اما setWebhook
    # خودکار انجام نمی‌شود و باید دستی/از زیرساخت خودتان set شود)
    public_base_url: str = ""
    # راز مسیر وب‌هوک در «استقرار تک‌کاربره» (بدون tenant): آدرس می‌شود
    # /api/v1/webhooks/{platform}/{webhook_secret} — در حالت چندمستأجری راز
    # هر اتصال در DB ساخته می‌شود و این مقدار فقط برای مستأجر system است.
    webhook_secret: str = ""
    # ⭐ توکن امضای وب‌هوک (اختیاری ولی توصیه‌شده): اگر تنظیم شود، هر Update باید
    # هدر ``X-Telegram-Bot-Api-Secret-Token`` (Telegram) / معادل بله را با همین
    # مقدار بیاورد (مقایسهٔ constant-time). راز مسیر به‌تنهایی کافی نیست چون در
    # لاگ‌های پروک/referrer نشت می‌کند. خالی = فقط راز مسیر (legacy).
    webhook_secret_token: str = ""
    # حداکثر حجم بدنهٔ وب‌هوک (KB) — Updateهای بله/تلگرام کوچک‌اند؛ رد زودهنگام
    # برای جلوگیری از DoS حافظه با بدنهٔ چند-گیگابایتی.
    webhook_max_body_kb: int = 64
    # ⭐ محدودیت نرخ وب‌هوک (token bucket) — دفاع در برابر طوفان Update جعلی
    # یا retry loop نامحدود پیام‌رسان. به ازای هر راز مسیر، burst/rps جدا.
    # 0 = بدون محدودیت (legacy). پیش‌فرض ۳۰ req/s با burst ۶۰.
    webhook_rate_limit_rps: int = 30
    webhook_rate_limit_burst: int = 60
    # ⭐ بک‌اند توزیع‌شده: اگر تنظیم شود، rate limiter از Redis (atomیک Lua) استفاده
    # می‌کند تا چند نمونه پشت LB یک سقف مشترک داشته باشند. خالی → در-فرایندی.
    # ⭐ دور ۱۵: rate limit سطح API per-tenant — پاسخ 429 قراردادی + Retry-After.
    # مسیرهای مدیریتی (توکن داخلی) عمداً محدود نمی‌شوند تا عملیات قفل نشود. 0 = خاموش.
    api_rate_limit_rps: int = 50
    api_rate_limit_burst: int = 100
    # ⭐ دور ۱۵: کش خواندنِ نمای درخواست ارسال (polling مکرر کلاینت‌ها).
    # مرز عدم‌تازگی = TTL؛ مسیرهای تغییردهندهٔ درون همین فرایند invalidate می‌کنند.
    view_cache_enabled: bool = True
    view_cache_ttl_s: float = 2.0
    view_cache_maxsize: int = 256
    # ⭐ دور ۱۵: explorer مستندات (OpenAPI/Swagger) فقط برای مدیر — گیت توکن.
    # docs_url/redoc_url خاموش می‌مانند تا نسخهٔ بدون‌گیت از بیرون دیده نشود.
    docs_explorer_enabled: bool = True
    rate_limit_redis_url: str = ""
    # ⭐ دستورهای ربات بله (آپدیت سنگین دوم):
    # /stop|لغو → لغو رضایت + لغو ارسال‌های در صف (بدون پیام پاسخ — compliance).
    # /help|راهنما → پاسخ راهنمای متنی (billable، فقط به درخواست خودِ مشتری).
    bot_help_enabled: bool = True
    # پاسخ خودکار به بقیهٔ پیام‌های متنی مشتری در بله — پیش‌فرض خاموش تا هیچ
    # پیام billable اضافی نرود. /start، /stop و /help مستثنا هستند.
    bot_auto_reply_text: str = ""


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="SHM_", env_nested_delimiter="__", env_file=".env", extra="ignore"
    )

    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    security: SecuritySettings = Field(default_factory=SecuritySettings)
    storage: StorageSettings = Field(default_factory=StorageSettings)
    bale: BaleSettings = Field(default_factory=BaleSettings)
    bale_safir: BaleSafirSettings = Field(default_factory=BaleSafirSettings)
    smsir: SmsIrSettings = Field(default_factory=SmsIrSettings)
    eitaa: EitaaSettings = Field(default_factory=EitaaSettings)
    rubika: RubikaSettings = Field(default_factory=RubikaSettings)
    telegram_bot: TelegramBotSettings = Field(default_factory=TelegramBotSettings)
    telegram_user: TelegramUserSettings = Field(default_factory=TelegramUserSettings)
    worker: WorkerSettings = Field(default_factory=WorkerSettings)
    crm: CrmSettings = Field(default_factory=CrmSettings)
    api: ApiSettings = Field(default_factory=ApiSettings)
