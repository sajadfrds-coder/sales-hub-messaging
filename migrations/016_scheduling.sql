-- migration 016: بخش ۶ (بازیابی پس از بازیافت sandbox) — زمان‌بندی ارسال.
--
-- ⭐ «زمان‌بندی» بخش ۶ سند: درخواست ارسال باید بتواند برای آینده برنامه‌ریزی
-- شود و worker فقط آیتم‌هایِ «سررسیده» را بردارد (claim_due_items گیت
-- ``r.scheduled_at IS NULL OR r.scheduled_at <= now()`` دارد).
--
-- NULL (پیش‌فرض) = همان رفتار قبل: ارسال فوری پس از صف‌شدن.

ALTER TABLE send_requests
    ADD COLUMN IF NOT EXISTS scheduled_at TIMESTAMPTZ;

-- برداشتِ سریع آیتم‌های سررسیدهٔ یک درخواست زمان‌بندی‌شده (partial index).
CREATE INDEX IF NOT EXISTS ix_send_requests_scheduled
    ON send_requests (tenant_id, scheduled_at)
    WHERE scheduled_at IS NOT NULL AND status = 'QUEUED';
