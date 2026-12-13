-- Apply before upgrading the gateway. Historical rows have no verified charge.
ALTER TABLE usage_records
    ADD COLUMN IF NOT EXISTS charged_tokens BIGINT,
    ADD COLUMN IF NOT EXISTS settlement_state TEXT;
