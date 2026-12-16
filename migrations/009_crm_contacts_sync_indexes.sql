-- migration 009: ایندکس‌های سینک افزایشی + مخاطبین اخیر کمپین
--
-- پس از سینک افزایشی (watermark = MAX(crm_modify_date) WHERE tenant_id=$1)،
-- این کوئری روی tenantهای بزرگ seq scan می‌زد. با این partial index روی
-- (tenant_id, crm_modify_date DESC)، MAX به یک index-only scanِ تک‌ردیفی
-- تبدیل می‌شود (اولین برگهٔ index = بزرگترین مقدار).
--
-- همچنین campaign.py مخاطبین اخیر را ORDER BY last_synced_at DESC می‌کشد؛
-- بدون index پشتیبان، روی tenantهای بزرگ sort روی همهٔ ردیف‌ها بود.
--
-- هر دو idempotent (IF NOT EXISTS)؛ partial فقط ردیف‌های معنادار را می‌گیرد
-- تا حجم index کوچک بماند.
--
-- ⭐ مرتبط: نکتهٔ امنیتی — این ایندکس‌ها فقط خواندن را سریع می‌کنند و هیچ
-- مسیر نوشتن جدیدی به پیام‌گستر اضافه نمی‌کنند.

-- ۱) watermark سینک افزایشی: MAX(crm_modify_date) per tenant
CREATE INDEX IF NOT EXISTS idx_contacts_tenant_modifydate
    ON crm_contacts (tenant_id, crm_modify_date DESC)
    WHERE crm_modify_date <> '';

-- ۲) مخاطبین اخیر کمپین: ORDER BY last_synced_at DESC per tenant
CREATE INDEX IF NOT EXISTS idx_contacts_tenant_last_synced
    ON crm_contacts (tenant_id, last_synced_at DESC);
