-- دور ۱۴ (پاسخ به شکارچی باگ): یکتایی idempotency_key در دامنهٔ هر مستأجر.
--
-- تا امروز constraint سراسری بود (001_init.sql:78 ``UNIQUE``) و قرارداد
-- «پیشوند tenant_id» فقط عرفِ callerها بود (api/app.py:428). هر caller
-- آینده‌ای که پیشوند را جا بیندازد، کلید مستأجر دیگر را می‌بلعد
-- (DoS فضای کلید + اوراکلِ وجود) و SELECT تکراری بدون فیلتر tenant
-- شناسهٔ درخواست مستأجر دیگر را برمی‌گرداند. حالا قرارداد مکانیکی است.
--
-- بازگشت به عقب ممنوع: تست دور-۱۴ و شکارچی (bug_hunter) این را می‌سنجند.

ALTER TABLE send_requests
    DROP CONSTRAINT IF EXISTS send_requests_idempotency_key_key;

ALTER TABLE send_requests
    ADD CONSTRAINT send_requests_tenant_idempotency_key_key
    UNIQUE (tenant_id, idempotency_key);
