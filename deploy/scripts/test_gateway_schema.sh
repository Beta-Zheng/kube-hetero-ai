#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# Mock kubectl so a failed schema check cannot reach the build or rollout.
kubectl() {
    [[ "$1" == exec ]] || exit 3
    cat
    return "$mock_status"
}
export -f kubectl
export mock_status=0
check=$(bash check_gateway_schema.sh)
[[ "$check" == *pg_attribute* && "$check" != *ALTER* ]]
upgrade=$(bash check_gateway_schema.sh --migrate)
[[ "$upgrade" == *"charged_tokens BIGINT"*"usage_source TEXT"*pg_attribute* ]]
if bash check_gateway_schema.sh --invalid 2>/dev/null; then exit 1; fi
export mock_status=7
status=0
bash check_gateway_schema.sh --migrate >/dev/null || status=$?
[[ "$status" == 7 ]]
