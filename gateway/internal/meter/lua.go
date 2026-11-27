package meter

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const reserveLuaScript = `
local acctKey = KEYS[1]
local rpmCur  = KEYS[2]
local rpmPrev = KEYS[3]
local tpmCur  = KEYS[4]
local tpmPrev = KEYS[5]
local reqKey  = KEYS[6]

local reserveTokens = tonumber(ARGV[1])
local secInMin      = tonumber(ARGV[2])

local balance = tonumber(redis.call("HGET", acctKey, "balance"))
if not balance then
    return {0, "TENANT_NOT_INITIALIZED", 0, 0}
end
local frozen   = tonumber(redis.call("HGET", acctKey, "frozen") or "0")
local rpmLimit = tonumber(redis.call("HGET", acctKey, "rpm_limit") or "0")
local tpmLimit = tonumber(redis.call("HGET", acctKey, "tpm_limit") or "0")

local prevWeight = (60.0 - secInMin) / 60.0
local curRPM  = tonumber(redis.call("GET", rpmCur) or "0")
local prevRPM = tonumber(redis.call("GET", rpmPrev) or "0")
if rpmLimit > 0 and (prevRPM * prevWeight + curRPM + 1) > rpmLimit then
    return {0, "RPM_EXCEEDED", balance, frozen}
end

local curTPM  = tonumber(redis.call("GET", tpmCur) or "0")
local prevTPM = tonumber(redis.call("GET", tpmPrev) or "0")
if tpmLimit > 0 and (prevTPM * prevWeight + curTPM + reserveTokens) > tpmLimit then
    return {0, "TPM_EXCEEDED", balance, frozen}
end

if balance < reserveTokens then
    return {0, "INSUFFICIENT_QUOTA", balance, frozen}
end

local newBalance = redis.call("HINCRBY", acctKey, "balance", -reserveTokens)
local newFrozen  = redis.call("HINCRBY", acctKey, "frozen", reserveTokens)

redis.call("INCR", rpmCur)
redis.call("EXPIRE", rpmCur, 120)
redis.call("INCRBY", tpmCur, reserveTokens)
redis.call("EXPIRE", tpmCur, 120)

redis.call("HSET", reqKey, "reserved", reserveTokens, "state", "reserved", "tpm_key", tpmCur)
redis.call("EXPIRE", reqKey, 3600)

return {1, "OK", newBalance, newFrozen}
`

const settleLuaScript = `
local acctKey = KEYS[1]
local reqKey  = KEYS[2]
local actual  = tonumber(ARGV[1])

local state = redis.call("HGET", reqKey, "state")
if state ~= "reserved" then
    local b = tonumber(redis.call("HGET", acctKey, "balance") or "0")
    local f = tonumber(redis.call("HGET", acctKey, "frozen") or "0")
    local u = tonumber(redis.call("HGET", acctKey, "used") or "0")
    return {0, "ALREADY_SETTLED", b, f, u}
end

local reserved = tonumber(redis.call("HGET", reqKey, "reserved") or "0")
local tpmKey   = redis.call("HGET", reqKey, "tpm_key")
local balance  = tonumber(redis.call("HGET", acctKey, "balance") or "0")

local usedDelta = 0
local refund    = 0
local newBalance = balance

if actual <= reserved then
    refund = reserved - actual
    usedDelta = actual
    redis.call("HINCRBY", acctKey, "frozen", -reserved)
    newBalance = redis.call("HINCRBY", acctKey, "balance", refund)
else
    local extra = actual - reserved
    local deduct = math.min(balance, extra)
    usedDelta = reserved + deduct
    redis.call("HINCRBY", acctKey, "frozen", -reserved)
    newBalance = redis.call("HINCRBY", acctKey, "balance", -deduct)
end

local newFrozen = tonumber(redis.call("HGET", acctKey, "frozen") or "0")
local newUsed   = redis.call("HINCRBY", acctKey, "used", usedDelta)

if refund > 0 and tpmKey and tpmKey ~= "" then
    local curTPM = tonumber(redis.call("GET", tpmKey) or "0")
    local dec = math.min(curTPM, refund)
    if dec > 0 then
        redis.call("DECRBY", tpmKey, dec)
    end
end

redis.call("HSET", reqKey, "state", "settled", "actual", usedDelta)
return {1, "SETTLED", newBalance, newFrozen, newUsed}
`

// QuotaBalance represents a tenant's live token balance in Redis.
type QuotaBalance struct {
	Balance int64 `json:"balance"`
	Frozen  int64 `json:"frozen"`
	Used    int64 `json:"used"`
}

// ReserveResult holds the outcome of an atomic pre-flight reservation.
type ReserveResult struct {
	Allowed bool
	Reason  string
	Balance int64
	Frozen  int64
}

// SettleResult holds the outcome of an idempotent post-flight settlement.
type SettleResult struct {
	Settled bool
	Reason  string
	Balance int64
	Frozen  int64
	Used    int64
}

// RedisMeter executes atomic token reservation and settlement scripts in Redis.
type RedisMeter struct {
	rdb        *redis.Client
	reserveSha *redis.Script
	settleSha  *redis.Script
}

// NewRedisMeter wraps a Redis client with preloaded Lua scripts.
func NewRedisMeter(rdb *redis.Client) *RedisMeter {
	return &RedisMeter{
		rdb:        rdb,
		reserveSha: redis.NewScript(reserveLuaScript),
		settleSha:  redis.NewScript(settleLuaScript),
	}
}

func acctKey(tenantID string) string {
	return "quota:" + tenantID + ":acct"
}

func reqKey(tenantID, requestID string) string {
	return "quota:" + tenantID + ":req:" + requestID
}

// EnsureTenant initializes a tenant's Redis hash if not already present (HSETNX preserves live state).
func (m *RedisMeter) EnsureTenant(ctx context.Context, tenantID string, rpmLimit, tpmLimit int, balance int64) error {
	key := acctKey(tenantID)
	pipe := m.rdb.TxPipeline()
	pipe.HSetNX(ctx, key, "balance", balance)
	pipe.HSetNX(ctx, key, "frozen", 0)
	pipe.HSetNX(ctx, key, "used", 0)
	pipe.HSetNX(ctx, key, "rpm_limit", rpmLimit)
	pipe.HSetNX(ctx, key, "tpm_limit", tpmLimit)
	_, err := pipe.Exec(ctx)
	return err
}

// ResetTenant overwrites a tenant's Redis quota hash and clears recent rate-limit buckets.
func (m *RedisMeter) ResetTenant(ctx context.Context, tenantID string, rpmLimit, tpmLimit int, balance int64) error {
	key := acctKey(tenantID)
	pipe := m.rdb.TxPipeline()
	pipe.HSet(ctx, key, map[string]any{
		"balance":   balance,
		"frozen":    0,
		"used":      0,
		"rpm_limit": rpmLimit,
		"tpm_limit": tpmLimit,
	})
	now := time.Now().UTC()
	curMin := now.Unix() / 60
	prevMin := curMin - 1
	pipe.Del(ctx,
		fmt.Sprintf("quota:%s:rpm:%d", tenantID, curMin),
		fmt.Sprintf("quota:%s:rpm:%d", tenantID, prevMin),
		fmt.Sprintf("quota:%s:tpm:%d", tenantID, curMin),
		fmt.Sprintf("quota:%s:tpm:%d", tenantID, prevMin),
	)
	_, err := pipe.Exec(ctx)
	return err
}

// Reserve atomically checks RPM/TPM and freezes reserveTokens from the tenant balance.
func (m *RedisMeter) Reserve(ctx context.Context, tenantID, requestID string, reserveTokens int64) (ReserveResult, error) {
	now := time.Now().UTC()
	curMin := now.Unix() / 60
	prevMin := curMin - 1
	secInMin := now.Second()

	keys := []string{
		acctKey(tenantID),
		fmt.Sprintf("quota:%s:rpm:%d", tenantID, curMin),
		fmt.Sprintf("quota:%s:rpm:%d", tenantID, prevMin),
		fmt.Sprintf("quota:%s:tpm:%d", tenantID, curMin),
		fmt.Sprintf("quota:%s:tpm:%d", tenantID, prevMin),
		reqKey(tenantID, requestID),
	}
	res, err := m.reserveSha.Run(ctx, m.rdb, keys, reserveTokens, secInMin).Slice()
	if err != nil {
		return ReserveResult{}, err
	}
	return ReserveResult{
		Allowed: toInt64(res[0]) == 1,
		Reason:  fmt.Sprint(res[1]),
		Balance: toInt64(res[2]),
		Frozen:  toInt64(res[3]),
	}, nil
}

// Settle atomically reconciles frozen reservation against actualTokens.
func (m *RedisMeter) Settle(ctx context.Context, tenantID, requestID string, actualTokens int64) (SettleResult, error) {
	if actualTokens < 0 {
		actualTokens = 0
	}
	keys := []string{acctKey(tenantID), reqKey(tenantID, requestID)}
	res, err := m.settleSha.Run(ctx, m.rdb, keys, actualTokens).Slice()
	if err != nil {
		return SettleResult{}, err
	}
	return SettleResult{
		Settled: toInt64(res[0]) == 1,
		Reason:  fmt.Sprint(res[1]),
		Balance: toInt64(res[2]),
		Frozen:  toInt64(res[3]),
		Used:    toInt64(res[4]),
	}, nil
}

// GetBalance fetches the current balance, frozen, and used counters from Redis.
func (m *RedisMeter) GetBalance(ctx context.Context, tenantID string) (QuotaBalance, error) {
	vals, err := m.rdb.HMGet(ctx, acctKey(tenantID), "balance", "frozen", "used").Result()
	if err != nil {
		return QuotaBalance{}, err
	}
	return QuotaBalance{
		Balance: toInt64(vals[0]),
		Frozen:  toInt64(vals[1]),
		Used:    toInt64(vals[2]),
	}, nil
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}
