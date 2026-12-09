-- ============================================================================
-- Sales Hub Messaging — Migration 004: کمپین هوشمند + وب‌هوک استارت ربات
--
-- الف) messenger_connections.webhook_secret:
--     رازِ یکتای مسیر وب‌هوک هر اتصال بات (bale / telegram_bot). وقتی کاربر روی
--     «لینک استارت» پیامک‌شده کلیک می‌کند و /start <ref_code> به بات می‌رسد،
--     پلتفرم پیام‌رسان Update را به
--         POST /api/v1/webhooks/{platform}/{webhook_secret}
--     می‌فرستد. راز، اتصال (و در نتیجه مستأجر + کانال) را شناسایی می‌کند؛
--     بدون آن، URL عمومی وب‌هوک قابل حدس نباشد.
--
-- ب) فلوهای کمپین هوشمند (sending/campaign.py) جدول جدیدی نمی‌خواهند:
--     مخاطبان از crm_contacts خوانده، مسیر هر مخاطب (باتِ استارت‌شده یا
--     پیامک سفیر) انتخاب و نتیجه در همان send_requests/targets/items ثبت
--     می‌شود — کمپین همان درخواست ارسال است، فقط با «مسیریابی خودکار».
-- ============================================================================

ALTER TABLE messenger_connections
    ADD COLUMN IF NOT EXISTS webhook_secret TEXT NOT NULL DEFAULT '';

-- یکتایی راز وب‌هوک (فقط ردیف‌های دارای راز؛ خالی‌ها مجازند)
CREATE UNIQUE INDEX IF NOT EXISTS uq_conn_webhook_secret
    ON messenger_connections (webhook_secret)
    WHERE webhook_secret <> '';

-- جست‌وجوی سریع آیتم صف با کد پیگیری ref_code برای اتصال /start (webhook)
CREATE INDEX IF NOT EXISTS idx_sti_ref_code
    ON send_target_items (ref_code);
