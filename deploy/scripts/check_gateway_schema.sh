#!/usr/bin/env bash
set -euo pipefail

migrations="$(cd "$(dirname "$0")/../migrations" && pwd)"
local_db=false
if [[ ${1:-} == --local ]]; then
    local_db=true
    shift
fi

ddl=""
case "$*" in
    "") ;;
    --migrate)
        # 先读完所有文件，防止缺失文件时只执行一部分迁移。
        for file in 001_usage_settlement.sql 002_usage_source.sql 003_usage_target_node.sql; do
            sql=$(cat "$migrations/$file")
            [[ -n "$sql" ]] || exit 1
            ddl+="$sql"$'\n'
        done
        ;;
    *) echo "usage: $0 [--local] [--migrate]" >&2; exit 2 ;;
esac

run_sql() {
    if $local_db; then
        psql -X -v ON_ERROR_STOP=1 -1 -f - -d "${DATABASE_URL:?set DATABASE_URL}"
    else
        kubectl exec -i -n kube-hetero-ai deploy/postgres -- sh -c \
            'exec psql -X -v ON_ERROR_STOP=1 -1 -f - -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
    fi
}

check=$(cat <<'SQL'
DO $$
DECLARE
    col record;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute WHERE attrelid = 'usage_records'::regclass AND NOT attisdropped
          AND attname = 'target_node' AND atttypid = 'text'::regtype AND attnotnull
    ) THEN
        RAISE EXCEPTION 'Expected usage_records.target_node TEXT NOT NULL. See deploy/migrations before rollout.';
    END IF;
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
)
run_sql <<< "$ddl$check"
