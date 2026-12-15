-- migration 006: ایندکس‌های عملکردی برای reaper/claim/aggregate
--
-- این ایندکس‌ها بدون تغییر schema، فقط پرس‌وجوهای داغ را سریع می‌کنند:
--   1) reaper: SELECT/UPDATE ... WHERE status='SENDING' AND claimed_at < now()-interval
--      — ایندکس قبلی (idx_sti_stuck روی claimed_at) partial نبود و ردیف‌های
--      غیر-SENDING (claimed_at=NULL برای اکثر ردیف‌ها) را هم شامل می‌شد؛ نسخهٔ
--      partial فقط روی SENDING بسیار کوچک‌تر و سریع‌تر است.
--   2) crm_sync reaper: جاروب ردیف‌های SYNCING گیر‌کرده (status='SYNCING').
--   3) aggregate: _maybe_create_crm_sync با target_id فیلتر می‌کند.
--
-- همه با IF NOT EXISTS (idempotent)؛ safe برای re-run.

-- ۱) reaper worker_lost — partial روی SENDING
CREATE INDEX IF NOT EXISTS idx_sti_sending_claimed
    ON send_target_items (claimed_at)
    WHERE status = 'SENDING';

-- ۲) claim PENDING بر اساس next_attempt_at — ایندکس قبلی partial نبود؛ یک نسخهٔ
--    partial اکیداً کوچک‌تر است (فقط ردیف‌های واقعاً PENDING).
CREATE INDEX IF NOT EXISTS idx_sti_pending_due
    ON send_target_items (next_attempt_at)
    WHERE status = 'PENDING';

-- ۳) aggregate _maybe_create_crm_sync: SELECT ... WHERE target_id=$1
CREATE INDEX IF NOT EXISTS idx_sti_target
    ON send_target_items (target_id);

-- ۴) crm_sync reaper: جاروب SYNCING گیر‌کرده (worker sync پس از crash)
CREATE INDEX IF NOT EXISTS idx_cas_syncing
    ON crm_activity_sync (updated_at)
    WHERE status = 'SYNCING';

-- ۵) جست‌وجوی مخاطب CRM با شماره (campaign dedup / register lookup)
CREATE INDEX IF NOT EXISTS idx_contacts_tenant_phone
    ON crm_contacts (tenant_id, mobile_phone)
    WHERE mobile_phone <> '';

-- ۶) تشخیص اتصال از راز وب‌هوک (find_connection_by_webhook_secret)
CREATE INDEX IF NOT EXISTS idx_conn_webhook_secret
    ON messenger_connections (webhook_secret)
    WHERE webhook_secret <> '' AND status <> 'DISABLED';
