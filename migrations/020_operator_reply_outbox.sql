-- migration 020: گام ۵ (Issue #13) — پاسخ کارشناس از صف پایدار Outbox
--
-- ⭐ انگیزه: تا اینجا «پاسخ اپراتور» تنها مسیر خروجی بود که مستقیماً adapter
-- را صدا می‌زد و «بعد از ارسال» در DB ثبت می‌شد؛ در شکست DB پس از ارسال،
-- پیامِ ارسال‌شده بدون سابقه می‌ماند (نقض قرارداد «هیچ ارسال خروجی موفق از
-- مسیر ثبت‌نشده عبور نکند»). از این migration به بعد پاسخ کارشناس هم مثل
-- پاسخ ربات از همان صف پایدار send_requests/send_target_items عبور می‌کند:
-- enqueue در لحظهٔ API، ارسال/تلاش‌مجدد توسط Worker، ثبت ترد + رویداد +
-- ممیزی + سابقهٔ CRM در finalize.
--
-- ۱) ستون‌های متادیتای اپراتور روی خود درخواست (هم‌تراکنش با create):
--    * operator_reply_to — پیام ورودیِ مرجع (is_reply بسته می‌شود در finalize)؛
--    * operator_actor   — actor ممیزی (hash کلید API / نام کارشناس)؛
--    هر دو NULL برای درخواست‌های غیر-اپراتور؛ سربار صفر.
-- ۲) گسترش CHECK روی purpose با مقدار نو 'OPERATOR_REPLY' — تا صف،
--    گاردهای رضایت purpose-آگاه و گزارش‌ها بتوانند پاسخ کارشناس را از
--    کمپین و پاسخ ربات تفکیک کنند (سند ۱۱.۲: purpose نوع عملیات است).

ALTER TABLE send_requests
    ADD COLUMN IF NOT EXISTS operator_reply_to BIGINT;

ALTER TABLE send_requests
    ADD COLUMN IF NOT EXISTS operator_actor TEXT;

-- نام قیدِ خودکارِ «ستون + CHECK» در PostgreSQL: <table>_<column>_check
ALTER TABLE send_requests DROP CONSTRAINT IF EXISTS send_requests_purpose_check;

ALTER TABLE send_requests ADD CONSTRAINT send_requests_purpose_check
    CHECK (purpose IN ('MARKETING_CAMPAIGN', 'CONVERSATION_REPLY', 'OPERATOR_REPLY'));
