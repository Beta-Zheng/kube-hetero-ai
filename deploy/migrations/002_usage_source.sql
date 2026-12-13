ALTER TABLE usage_records
    ADD COLUMN IF NOT EXISTS usage_source TEXT,
    ADD COLUMN IF NOT EXISTS upstream_prompt_tokens INTEGER,
    ADD COLUMN IF NOT EXISTS upstream_completion_tokens INTEGER;
