"""پیکربندی متمرکز — همهٔ مقادیر از محیط/`.env` با پیشوند ``SHM_`` خوانده می‌شوند.

الگوی نام‌گذاری متغیرها: ``SHM_<بخش>__<فیلد>``  (مثال: ``SHM_BALE__TOKEN``)
"""

from __future__ import annotations

from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class DatabaseSettings(BaseModel):
    url: str = "postgresql://sales_hub:sales_hub@localhost:5432/sales_hub"


class SecuritySettings(BaseModel):
    """کلید Fernet برای رمزنگاری ستون‌های *_encrypted (توکن و handle).

    در استقرار واقعی این کلید در Secret Manager/فایل محافظت‌شده نگه داشته
    می‌شود و از DB جدا است (FR-017).
    """

    master_key: str = ""


class StorageSettings(BaseModel):
    root: str = "/srv/sales-hub/storage"


class BaleSettings(BaseModel):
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


class BaleSafirSettings(BaseModel):
    """سرویس سفیر بله — ارسال سازمانی با «شماره موبایل» (docs.bale.ai/safir).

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


class EitaaSettings(BaseModel):
    token: str = ""
    base_url: str = "https://eitaayar.ir/api"
    proxy: str | None = None
    min_interval_s: float = 1.0
    max_document_mb: int = 30  # عدد قطعی نیست؛ در POC تأیید شود


class RubikaSettings(BaseModel):
    token: str = ""
    base_url: str = "https://botapi.rubika.ir/v3"
    proxy: str | None = None
    min_interval_s: float = 1.0
    max_document_mb: int = 50  # عدد قطعی نیست؛ در POC تأیید شود


class TelegramBotSettings(BaseModel):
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
    batch_size: int = 10
    poll_interval_s: float = 2.0
    max_attempts: int = 5
    backoff_base_s: float = 30.0
    backoff_factor: float = 2.0
    backoff_cap_s: float = 900.0
    jitter: float = 0.2
    sending_lease_s: int = 300  # اگر SENDING بیشتر از این طول بکشد → UNKNOWN


class CrmSettings(BaseModel):
    """سرویس‌های SOAP پیام‌گستر (BusinessNote) — WSDL نصب سازمان."""

    wsdl_url: str = ""
    username: str = ""
    password: str = ""
    crm_object_type_code: str = ""
    timeout_s: float = 30.0


class ApiSettings(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8080
    internal_token: str = ""  # هدر X-Internal-Token برای API داخلی


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="SHM_", env_nested_delimiter="__", env_file=".env", extra="ignore"
    )

    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    security: SecuritySettings = Field(default_factory=SecuritySettings)
    storage: StorageSettings = Field(default_factory=StorageSettings)
    bale: BaleSettings = Field(default_factory=BaleSettings)
    bale_safir: BaleSafirSettings = Field(default_factory=BaleSafirSettings)
    eitaa: EitaaSettings = Field(default_factory=EitaaSettings)
    rubika: RubikaSettings = Field(default_factory=RubikaSettings)
    telegram_bot: TelegramBotSettings = Field(default_factory=TelegramBotSettings)
    telegram_user: TelegramUserSettings = Field(default_factory=TelegramUserSettings)
    worker: WorkerSettings = Field(default_factory=WorkerSettings)
    crm: CrmSettings = Field(default_factory=CrmSettings)
    api: ApiSettings = Field(default_factory=ApiSettings)
