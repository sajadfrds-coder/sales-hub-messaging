-- migration 008: پاکسازی ایندکس‌های تکراری + ایندکس‌های گمشدهٔ پرفورمنس
--
-- پیدا شده توسط ممیزی پرفورمنس (8 میکرو-ایجنت). دو دسته:
--
-- A) DROP ایندکس‌های تکراری (write amplification روی گرم‌ترین جدول‌ها):
--    هر INSERT/UPDATE روی send_target_items قبلاً 3-5 ایندکس اضافی به‌روز
--    می‌کرد که نسخهٔ partial/UNIQUE آن‌ها از قبل وجود داشت.
--
-- B) ADD ایندکس‌های گمشده روی مسیرهای داغ:
--    - reaper صف CRM روی claimed_at فیلتر می‌کند ولی ایندکس روی updated_at بود
--      → seq scan هر بار. حالا روی claimed_at.
--    - claimDueItems روی platform فیلتر می‌کند ولی ایندکس فقط next_attempt_at
--      داشت → heap-filter زیاد وقتی یک کانال غالب است. حالا (platform, next_attempt_at).
--    - مسیریابی کمپین (bot/sms map) روی (tenant_id, platform, crm_identity_id)
--      با status/consent فیلتر می‌کرد ولی فقط ایندکس bare crm_identity_id بود
--      → اسکن بین‌مستأجری. حالا partial روی VERIFIED+GRANTED.
--
-- همه با IF EXISTS / IF NOT EXISTS (idempotent)؛ safe برای re-run.

-- A) حذف تکراری‌ها ----------------------------------------------------------

-- idx_sti_due (001) == idx_sti_pending_due (006) — هر دو (next_attempt_at) WHERE PENDING
DROP INDEX IF EXISTS idx_sti_due;

-- idx_sti_stuck (001) == idx_sti_sending_claimed (006) — هر دو (claimed_at) WHERE SENDING
DROP INDEX IF EXISTS idx_sti_stuck;

-- idx_sti_ref_code (004) تکرارِ قید UNIQUE(ref_code) (001:130) است که خودش btree می‌سازد
DROP INDEX IF EXISTS idx_sti_ref_code;

-- idx_crm_contacts_mobile (003) زیر‌مجموعهٔ idx_contacts_tenant_phone (006) است
-- (همان ستون‌ها ولی نسخهٔ 006 partial و کوچک‌تر است)
DROP INDEX IF EXISTS idx_crm_contacts_mobile;

-- idx_cas_syncing (006) روی updated_at بود ولی reaper/worker روی claimed_at فیلتر
-- می‌کنند → هرگز استفاده نمی‌شد. نسخهٔ صحیح پایین اضافه می‌شود.
DROP INDEX IF EXISTS idx_cas_syncing;

-- B) ایندکس‌های گمشده -------------------------------------------------------

-- reaper صف CRM: جاروب SYNCING گیر‌کرده بر اساس claimed_at (نه updated_at)
CREATE INDEX IF NOT EXISTS idx_cas_syncing_claimed
    ON crm_activity_sync (claimed_at)
    WHERE status = 'SYNCING';

-- claimDueItems: WHERE status='PENDING' AND platform = ANY($1) AND next_attempt_at<=now()
-- وقتی یک کانال غالب است، ایندکس قبلی (فقط next_attempt_at) ردیف‌های کانال‌های
-- دیگر را هم اسکن می‌کرد؛ نسخهٔ composite روی (platform, next_attempt_at) اسکن
-- را به slice همان کانال محدود می‌کند.
CREATE INDEX IF NOT EXISTS idx_sti_pending_platform_due
    ON send_target_items (platform, next_attempt_at)
    WHERE status = 'PENDING';

-- مسیریابی کمپین (campaign.py bot_map/sms_map): WHERE tenant_id=$1 AND platform=$2
-- AND crm_identity_id=ANY($3) AND status='VERIFIED' AND consent_status='GRANTED'
-- ایندکس قبلی فقط bare crm_identity_id بود → اسکن بین‌مستأجری. نسخهٔ partial
-- composite روی (tenant_id, platform, crm_identity_id) فقط ردیف‌های واجد شرایط را
-- پوشش می‌دهد.
CREATE INDEX IF NOT EXISTS idx_contacts_tenant_identity_verified
    ON customer_messenger_contacts (tenant_id, platform, crm_identity_id)
    WHERE status = 'VERIFIED' AND consent_status = 'GRANTED';
