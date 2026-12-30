-- migration 015: بخش ۳ اپدیت فوق‌سنگین — سوابق کامل در CRM
--
-- ۱) پرچم crm_synced روی پیام‌های ترد: پنل/ترد می‌داند کدام پیام‌ها
--    سابقهٔ CRM گرفته‌اند (JOIN با crm_activity_sync لازم نیست).
--    worker سینک بعد از SYNCED مهر می‌کند؛ پیام‌های «هم-اتصالی» مهر می‌شوند.
-- ۲) ستون‌های مکمل سابقهٔ ورودی: media_type/caption — رندر CRM
--    «عکس با متن» را خوانا نشان می‌دهد (قبلاً فقط متن خالی).
--
-- تراکنشی/پایه: هیچ ردیفی نمی‌سازد؛ ALTER سبک (default NULL).

ALTER TABLE conversation_messages
    ADD COLUMN IF NOT EXISTS crm_synced BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE conversation_messages
    ADD COLUMN IF NOT EXISTS media_kind TEXT,
    ADD COLUMN IF NOT EXISTS caption TEXT;

-- نمای «آخرین وضعیت سینک هر ترد» برای badge پنل/SDK
CREATE INDEX IF NOT EXISTS idx_conv_messages_unsynced
    ON conversation_messages (tenant_id, contact_id)
    WHERE crm_synced = FALSE AND direction = 'in';
