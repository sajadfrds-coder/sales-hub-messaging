-- migration 011: سینک «سابقهٔ مکالمهٔ بله» با پروندهٔ مشتری پیام‌گستر
--
-- ⭐ خواستهٔ کاربر: سنگین‌ترین آپدیتِ سینکِ «بله ↔ پیام‌گستر» — انتقال سوابق و
-- ایجاد سابقه در پروندهٔ مشتری (BusinessNote). دو نوع ردیف از این پس در صف
-- ``crm_activity_sync`` می‌نشیند:
--   * خروجی: هر ارسال موفق/نامشخصِ بله (target:{target_id}) — مثل قبل؛
--   * ورودی: هر پیام دریافتی از مشتری در بله (inbound:{tenant}:{update_key})
--     که تا امروز فقط /start هندل می‌شد و «هیچ‌جا» ثبت نمی‌شد.
--
-- چرا تغییر schema؟ نسخهٔ قبلی ``target_id UUID NOT NULL UNIQUE`` بود — یعنی
-- هر ردیفِ صف باید به یک «مقصدِ ارسال» می‌رسید. پیامِ ورودیِ مشتری هیچ target
-- ندارد (پاسخ طبیعی مشتری به بات است، نه محصول ارسالی ما). پس:
--   1) target_id اختیاری می‌شود؛
--   2) قید UNIQUE(target_id) حذف می‌شود — نگهبانِ یکتایی، از این پس
--      ``idempotency_key UNIQUE`` است (که همیشه بوده و برای هر دو نوع ردیف
--      کلیدِ پایدار دارد؛ تکرارِ وب‌هوک/backfill هرگز ردیف دوباره نمی‌سازد).
--
-- نکتهٔ سازگاری: ``ON CONFLICT (idempotency_key) DO NOTHING`` در مسیرهای
-- درج (live/backfill) از قبل با همین کلید کار می‌کند؛ هیچ مهاجرت داده لازم
-- نیست — ردیف‌های قدیمی target_id دارند و همچنان معتبرند.

ALTER TABLE crm_activity_sync
    ALTER COLUMN target_id DROP NOT NULL;

ALTER TABLE crm_activity_sync
    DROP CONSTRAINT IF EXISTS crm_activity_sync_target_id_key;

-- FK حفظ می‌شود (target_id یا NULL است یا به مقصدِ واقعی می‌رسد).
