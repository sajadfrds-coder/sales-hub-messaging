-- migration 019: گام ۴ (Issue #12) — ترتیب قطعی ثبت سوابق در سطح دیتابیس.
--
-- CLAIM_SQL (crm_sync/worker.py) از این پس فقط «سرِ زنجیرهٔ» هر
-- (مستأجر، هویت) را برمی‌دارد:
--     AND NOT EXISTS (
--         SELECT 1 FROM crm_activity_sync p
--         WHERE p.tenant_id = s.tenant_id
--           AND p.crm_identity_id = s.crm_identity_id
--           AND p.status <> 'SYNCED'
--           AND (p.sequence, p.id) < (s.sequence, s.id))
-- یعنی: ردیف بعدی یک مشتری تا SYNCED شدن قبلی قابل claim نیست. این همان
-- «هماهنگی در خود DB» است که Issue #12 می‌خواست — نه retry پیامِ بعدی را
-- جلو نمی‌اندازد و نه دو Worker موازی ردیف‌های یک مشتری را ثبت می‌کنند.
--
-- این زیرکوئری همبسته به ایندکس جزئیِ «ردیف‌های ناتمام» نیاز دارد تا سرِ
-- زنجیره با یک index scan کوچک پیدا شود؛ بدون آن هر claim باید کل
-- تاریخچهٔ SYNCED‌شدهٔ مشتری را می‌اسکید (صف بالنده = اسکن‌های شونده).
--
-- ایندکس ix_cas_identity_sequence (migration 018) برای سایر مصرف‌کننده‌ها
-- (مثل نمای crm-history که WHERE crm_identity_id = $1 دارد) نگه داشته
-- می‌شود — این کوئری فیلتر status ندارد و ایندکس جزئی قابل استفاده نیست.

-- CONCURRENTLY: این جدول هیچ purge/retention ندارد (هر سابقهٔ سینک‌شده
-- می‌ماند) و ساخت ایندکس بدون آن، SHARE lock می‌گیرد و تمام INSERT/UPDATE
-- را تا پایان ساخت بلوکه می‌کرد — وب‌هوکِ fail-closed گام ۳ در همان پنجره
-- 503 می‌داد. runner مهاجرت کلیدواژهٔ concurrently را می‌شناسد و فایل را
-- autocommit (خارج از تراکنش — الزام Postgres) اجرا می‌کند.
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_cas_identity_open
    ON crm_activity_sync (tenant_id, crm_identity_id, sequence, id)
    WHERE status <> 'SYNCED';
