-- migration 007: دفع تحویل تکراری وب‌هوک (dedup update_id)
--
-- ⭐ انگیزه: تلگرام/بله وقتی پاسخ 200 به‌موقع برنگردد، همان Update را (پیش‌فرض
-- تا ~۳ بار با backoff) دوباره تحویل می‌دهند. هندلر /start پیام خوش‌آمدگویی
-- (billable، بدون idempotency) را قبل از برگرداندن 200 می‌فرستد، و هیچ dedup
-- روی update_id نداشت → هر /start تا ۳ پیام خوش‌آمد = ۳ اعتبار.
--
-- این جدول با UNIQUE(tenant_id, platform, update_id) دفع تکراری را اتمیک
-- می‌کند: اولین تحویل INSERT می‌شود (برگشت id) و تحویل‌های بعدی ON CONFLICT
-- می‌خورند (هیچ ساید-افکتی، فقط 200 فوری).
--
-- اگر update_id در payload نبود (برخی پلتفرم‌ها/نوع‌های Update)، یک کلید
-- fallback از (chat_id, message_id, date) ساخته می‌شود؛ نبودِ کلید = بدون
-- dedup (بسیار نادر).

CREATE TABLE IF NOT EXISTS inbound_update_log (
    id          BIGSERIAL PRIMARY KEY,
    tenant_id   UUID NOT NULL,
    platform    TEXT NOT NULL,
    update_id   TEXT NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_inbound_update
    ON inbound_update_log (tenant_id, platform, update_id);

-- پاکسازی دوره‌ای برای جلوگیری از رشد نامحدود (تحویل‌های قدیمی‌تر از ۷ روز
-- دیگر تکراری نمی‌شوند؛ تلگرام最多 ~۲۴ ساعت retry می‌دهد). اگر pg_cron موجود
-- است: SELECT cron.schedule('shm_inbound_cleanup','0 3 * * *',$$DELETE FROM
-- inbound_update_log WHERE received_at < now() - interval '7 days'$$);
CREATE INDEX IF NOT EXISTS idx_inbound_update_received
    ON inbound_update_log (received_at);
