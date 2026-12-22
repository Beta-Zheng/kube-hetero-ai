#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# Mock kubectl so a failed schema check cannot reach the build or rollout.
kubectl() {
    [[ "$1" == exec && "$*" == *"-1 -f -"* ]] || exit 3
    cat
    return "$mock_status"
}
psql() {
    [[ "$*" == *"-1 -f - -d mock" ]] || exit 4
    cat
    return "$mock_status"
}
export -f kubectl psql
export mock_status=0
check=$(bash check_gateway_schema.sh)
[[ "$check" == *pg_attribute*target_node* && "$check" != *ALTER* ]]
upgrade=$(bash check_gateway_schema.sh --migrate)
[[ "$upgrade" == *"charged_tokens BIGINT"*"usage_source TEXT"*"TO target_node"*pg_attribute* ]]
local_upgrade=$(DATABASE_URL=mock bash check_gateway_schema.sh --local --migrate)
[[ "$local_upgrade" == "$upgrade" ]]
if bash check_gateway_schema.sh --invalid 2>/dev/null; then exit 1; fi
export mock_status=7
status=0
bash check_gateway_schema.sh --migrate >/dev/null || status=$?
[[ "$status" == 7 ]]
