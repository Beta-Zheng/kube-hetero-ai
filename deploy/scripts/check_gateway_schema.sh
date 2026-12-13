#!/usr/bin/env bash
set -euo pipefail

migrations="$(cd "$(dirname "$0")/../migrations" && pwd)"
run_sql() {
    kubectl exec -i -n kube-hetero-ai deploy/postgres -- sh -c \
        'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
}

case "$*" in
    "") ;;
    --migrate) run_sql < "$migrations/001_usage_settlement.sql"
        run_sql < "$migrations/002_usage_source.sql" ;;
    *) echo "usage: $0 [--migrate]" >&2; exit 2 ;;
esac

run_sql <<'SQL'
DO $$
DECLARE
    col record;
BEGIN
    FOR col IN SELECT * FROM (VALUES
        ('charged_tokens', 'bigint'),
        ('settlement_state', 'text'),
        ('usage_source', 'text'),
        ('upstream_prompt_tokens', 'integer'),
        ('upstream_completion_tokens', 'integer')
    ) AS expected(name, kind)
    LOOP
        IF NOT EXISTS (
            SELECT 1 FROM pg_attribute
            WHERE attrelid = 'usage_records'::regclass AND NOT attisdropped
              AND attname = col.name AND atttypid = col.kind::regtype AND NOT attnotnull
        ) THEN
            RAISE EXCEPTION 'Expected usage_records.% to be nullable %. Check deploy/migrations before rollout.', col.name, col.kind;
        END IF;
    END LOOP;
END $$;
SQL
