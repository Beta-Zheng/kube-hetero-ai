package meter

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// 在同一脚本中检查并扣减余额，避免并发请求重复使用同一笔额度。
//
// RPM 和 TPM 按当前分钟计数加上上一分钟的加权计数估算，计数键保留 120 秒。
// 待结算记录不自动过期，结算成功后保留 1 小时供重放。
const reserveLuaScript = `
-- KEYS: 1=账户hash, 2/3=当前/上一分钟RPM桶, 4/5=当前/上一分钟TPM桶, 6=请求状态hash, 7=按预扣时间排序的待结算请求, 8=账本流
local acctKey = KEYS[1]
local rpmCur  = KEYS[2]
local rpmPrev = KEYS[3]
local tpmCur  = KEYS[4]
local tpmPrev = KEYS[5]
local reqKey  = KEYS[6]

-- ARGV: 1=本次预扣的token数, 2=当前分钟已过去的秒数, 3=Unix 毫秒, 4=请求 ID, 5=积压阈值
local reserveTokens = tonumber(ARGV[1])
local secInMin      = tonumber(ARGV[2])

-- 租户未初始化时直接拒绝，避免误把 nil 当成 0 而放行
local balance = tonumber(redis.call("HGET", acctKey, "balance"))
if not balance then
    return {0, "TENANT_NOT_INITIALIZED", 0, 0}
end
local frozen   = tonumber(redis.call("HGET", acctKey, "frozen") or "0")
local epoch = redis.call("HGET", acctKey, "epoch") or "0"
if reserveTokens <= 0 then
    return {0, "INVALID_RESERVATION", balance, frozen}
end
if redis.call("EXISTS", reqKey) == 1 then
    local state = redis.call("HGET", reqKey, "state")
    if state == "settled" then
        return {0, "ALREADY_SETTLED", balance, frozen}
    end
    if state ~= "reserved" or (redis.call("HGET", reqKey, "epoch") or "0") ~= epoch
        or tonumber(redis.call("HGET", reqKey, "reserved")) ~= reserveTokens then
        return {0, "RESERVATION_CONFLICT", balance, frozen}
    end
    return {1, "ALREADY_RESERVED", balance, frozen}
end
if redis.call("ZSCORE", KEYS[7], ARGV[4]) then
    return {0, "RESERVATION_CONFLICT", balance, frozen}
end
-- 积压只限制新请求，已受理请求仍可写入账本。
if redis.call("XLEN", KEYS[8]) >= tonumber(ARGV[5]) then
    return {0, "LEDGER_BACKLOG", balance, frozen}
end
local rpmLimit = tonumber(redis.call("HGET", acctKey, "rpm_limit") or "0")
local tpmLimit = tonumber(redis.call("HGET", acctKey, "tpm_limit") or "0")

-- 上一分钟权重随时间线性衰减，实现滑动窗口而非固定窗口
local prevWeight = (60.0 - secInMin) / 60.0
-- RPM 按请求次数计数，本次请求固定加 1
local curRPM  = tonumber(redis.call("GET", rpmCur) or "0")
local prevRPM = tonumber(redis.call("GET", rpmPrev) or "0")
if rpmLimit > 0 and (prevRPM * prevWeight + curRPM + 1) > rpmLimit then
    return {0, "RPM_EXCEEDED", balance, frozen}
end

-- TPM 按 token 量计数，使用预估的 reserveTokens
local curTPM  = tonumber(redis.call("GET", tpmCur) or "0")
local prevTPM = tonumber(redis.call("GET", tpmPrev) or "0")
if tpmLimit > 0 and (prevTPM * prevWeight + curTPM + reserveTokens) > tpmLimit then
    return {0, "TPM_EXCEEDED", balance, frozen}
end

-- 限流通过后仍需余额校验，防止预扣把余额扣成负数
if balance < reserveTokens then
    return {0, "INSUFFICIENT_QUOTA", balance, frozen}
end

-- 从可用余额转移到冻结额度，请求结束时再按实际用量结算
local newBalance = redis.call("HINCRBY", acctKey, "balance", -reserveTokens)
local newFrozen  = redis.call("HINCRBY", acctKey, "frozen", reserveTokens)

-- 累加当前分钟的限流计数并设置 120s 过期，避免永久残留
redis.call("INCR", rpmCur)
redis.call("EXPIRE", rpmCur, 120)
redis.call("INCRBY", tpmCur, reserveTokens)
redis.call("EXPIRE", tpmCur, 120)

-- 记录预扣量、状态与所用 TPM 桶，结算脚本据此做幂等与多退少补
redis.call("HSET", reqKey, "reserved", reserveTokens, "state", "reserved", "tpm_key", tpmCur, "epoch", epoch)
redis.call("ZADD", KEYS[7], ARGV[3], ARGV[4])

return {1, "OK", newBalance, newFrozen}
`

// settleLuaScript 在请求完成后原子地把预扣额度按实际用量结算：
// 少用则退还差额，多用则从余额补扣（最多扣到余额为 0），并累加 used 累计用量。
//
// 幂等性：只有 state 仍为 "reserved" 才会执行，重复结算会返回 ALREADY_SETTLED，
// 避免断连回调与正常返回路径同时结算造成双重扣费。
// 退还时会同步回退预扣阶段累加的 TPM 计数，使限流统计贴合真实消耗。
const settleLuaScript = `
-- KEYS: 1=账户hash, 2=请求状态hash, 3=待结算索引, 4=账本流; ARGV: 1=实际消耗token数, 2=请求 ID, 3=用量 JSON
local acctKey = KEYS[1]
local reqKey  = KEYS[2]
local actual  = tonumber(ARGV[1])

-- 旧记录没有 reported 字段，只保留了实际扣款。
local state = redis.call("HGET", reqKey, "state")
if state ~= "reserved" then
    local b = tonumber(redis.call("HGET", acctKey, "balance") or "0")
    local f = tonumber(redis.call("HGET", acctKey, "frozen") or "0")
    local u = tonumber(redis.call("HGET", acctKey, "used") or "0")
    local reason = "INVALID_STATE"
    if not state and redis.call("EXISTS", reqKey) == 0 then
        reason = "RESERVATION_MISSING"
    elseif state == "settled" then
        local reported = tonumber(redis.call("HGET", reqKey, "reported") or redis.call("HGET", reqKey, "actual"))
        local charged = tonumber(redis.call("HGET", reqKey, "actual"))
        if reported and charged then
            if reported == actual then
                return {0, "ALREADY_SETTLED", b, f, u, charged, redis.call("HEXISTS", reqKey, "event_id")}
            end
            reason = "SETTLEMENT_CONFLICT"
        end
    end
    return {0, reason, b, f, u}
end

local reserved = tonumber(redis.call("HGET", reqKey, "reserved") or "0")
local tpmKey   = redis.call("HGET", reqKey, "tpm_key")
local balance  = tonumber(redis.call("HGET", acctKey, "balance") or "0")

local frozen = tonumber(redis.call("HGET", acctKey, "frozen") or "0")
local used = tonumber(redis.call("HGET", acctKey, "used") or "0")
if (redis.call("HGET", reqKey, "epoch") or "0") ~= (redis.call("HGET", acctKey, "epoch") or "0") then
    return {0, "ACCOUNT_CHANGED", balance, frozen, used}
end
if not balance or not frozen or not used or used < 0 or used % 1 ~= 0 then
    return {0, "INVALID_STATE", 0, 0, 0}
end
if not reserved or reserved <= 0 or frozen < reserved or not redis.call("HGET", acctKey, "balance") then
    return {0, "INVALID_STATE", balance, frozen, used}
end
-- Lua 运行时错误不会回滚已执行的写入，先读取索引和限流桶。
local score = redis.call("ZSCORE", KEYS[3], ARGV[2])
-- 人工解冻只能处理核对过的那次预扣。
if ARGV[4] and (not score or tonumber(score) ~= tonumber(ARGV[4])) then
    return {0, "RESERVATION_CONFLICT", balance, frozen, used}
end
if ARGV[3] ~= "" then redis.call("XLEN", KEYS[4]) end
local curTPM = 0
if tpmKey and tpmKey ~= "" then
    curTPM = tonumber(redis.call("GET", tpmKey) or "0")
    if not curTPM then return {0, "INVALID_STATE", balance, frozen, used} end
end
local usedDelta = 0
local refund    = 0
local newBalance = balance

-- 少用：解冻全部预扣，仅把差额退还余额
if actual <= reserved then
    refund = reserved - actual
    usedDelta = actual
    redis.call("HINCRBY", acctKey, "frozen", -reserved)
    newBalance = redis.call("HINCRBY", acctKey, "balance", refund)
-- 多用：解冻预扣后从余额补扣超额部分，扣款上限为当前余额
else
    local extra = actual - reserved
    local deduct = math.min(balance, extra)
    usedDelta = reserved + deduct
    redis.call("HINCRBY", acctKey, "frozen", -reserved)
    newBalance = redis.call("HINCRBY", acctKey, "balance", -deduct)
end

local newFrozen = tonumber(redis.call("HGET", acctKey, "frozen") or "0")
local newUsed   = redis.call("HINCRBY", acctKey, "used", usedDelta)

-- 退还的额度不应继续占用 TPM 限流窗口，按实际退还量回退计数
if refund > 0 and tpmKey and tpmKey ~= "" then
    local dec = math.min(curTPM, refund)
    if dec > 0 then
        redis.call("DECRBY", tpmKey, dec)
    end
end

-- 事件保存结算时算出的成本，重放时不再查询当前单价。
if ARGV[3] ~= "" then
    local eventID = redis.call("XADD", KEYS[4], "*", "usage", ARGV[3], "charged", usedDelta)
    redis.call("HSET", reqKey, "event_id", eventID)
end
-- 标记已结算，并保存本次实际计费 token 数
redis.call("HSET", reqKey, "state", "settled", "actual", usedDelta, "reported", actual)
redis.call("EXPIRE", reqKey, 3600)
redis.call("ZREM", KEYS[3], ARGV[2])
return {1, "SETTLED", newBalance, newFrozen, newUsed, usedDelta}
`

// QuotaBalance 表示租户在 Redis 中的实时 token 计数。
type QuotaBalance struct {
	Balance int64 `json:"balance"`
	Frozen  int64 `json:"frozen"`
	Used    int64 `json:"used"`
}

// Allowed 为 false 时 Reason 给出拒绝原因（如 RPM_EXCEEDED / INSUFFICIENT_QUOTA）。
type ReserveResult struct {
	Allowed bool
	Reason  string
	Balance int64
	Frozen  int64
}

// Settled 为 false 且 Reason 为 ALREADY_SETTLED 表示本次是重复结算。
type SettleResult struct {
	Recorded bool  // Lua 已随结算写入事件。
	Charged  int64 // 仅 SETTLED 或 ALREADY_SETTLED 时有效，可能小于申报量。
	Settled  bool
	Reason   string
	Balance  int64
	Frozen   int64
	Used     int64
}

// RedisMeter 在 Redis 中执行原子预扣与结算脚本。
// 两个字段缓存已注册脚本对象，go-redis 会优先用 EVALSHA 发送，减少脚本传输开销。
type RedisMeter struct {
	rdb        *redis.Client
	reserveSha *redis.Script
	settleSha  *redis.Script
	now        func() time.Time
}

// NewRedisMeter 用 Redis 客户端包装预注册的 Lua 脚本，构造计量器。
func NewRedisMeter(rdb *redis.Client) *RedisMeter {
	return &RedisMeter{
		rdb:        rdb,
		reserveSha: redis.NewScript(reserveLuaScript),
		settleSha:  redis.NewScript(settleLuaScript),
		now:        time.Now,
	}
}

func (m *RedisMeter) clock() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}

// acctKey 返回租户配额账户的 Redis hash 键名。
func acctKey(tenantID string) string {
	return "quota:" + tenantID + ":acct"
}

// reqKey 返回单个请求预扣状态的 Redis hash 键名。
func reqKey(tenantID, requestID string) string {
	return "quota:" + tenantID + ":req:" + requestID
}

func pendingKey(tenantID string) string {
	return "quota:" + tenantID + ":pending"
}

// EnsureTenant 在租户 Redis hash 不存在时初始化各字段。
// 使用 HSETNX 而非 HSET，确保重新加载元数据时不会覆盖运行中的实时余额。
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

// 重置时只移动索引，避免在 Redis 内遍历全部请求。旧请求的 hash 留作核对。
var resetQuota = redis.NewScript(`
local epoch = redis.call("HGET", KEYS[1], "epoch") or "0"
local archive = KEYS[2] .. ":archive:" .. epoch
local pending = redis.call("ZCARD", KEYS[2])
if pending > 0 and redis.call("EXISTS", archive) == 1 then
    return redis.error_reply("pending archive already exists")
end
redis.call("HINCRBY", KEYS[1], "epoch", 1)
if pending > 0 then redis.call("RENAME", KEYS[2], archive) end
redis.call("HSET", KEYS[1], "balance", ARGV[1], "frozen", 0, "used", 0,
    "rpm_limit", ARGV[2], "tpm_limit", ARGV[3])
return redis.call("DEL", KEYS[3], KEYS[4], KEYS[5], KEYS[6])
`)

func (m *RedisMeter) ResetTenant(ctx context.Context, tenantID string, rpmLimit, tpmLimit int, balance int64) error {
	minute := m.clock().Unix() / 60
	keys := []string{acctKey(tenantID), pendingKey(tenantID),
		fmt.Sprintf("quota:%s:rpm:%d", tenantID, minute),
		fmt.Sprintf("quota:%s:rpm:%d", tenantID, minute-1),
		fmt.Sprintf("quota:%s:tpm:%d", tenantID, minute),
		fmt.Sprintf("quota:%s:tpm:%d", tenantID, minute-1)}
	return resetQuota.Run(ctx, m.rdb, keys, balance, rpmLimit, tpmLimit).Err()
}

// Reserve 原子地检查 RPM/TPM 与余额，并从租户余额中冻结 reserveTokens。
// 按 UTC 分钟构造当前/上一两个窗口的 key 传给 Lua；secInMin 用于滑动窗口加权。
func (m *RedisMeter) Reserve(ctx context.Context, tenantID, requestID string, reserveTokens int64) (ReserveResult, error) {
	now := m.clock().UTC()
	curMin := now.Unix() / 60
	prevMin := curMin - 1
	secInMin := now.Second()

	// KEYS 顺序必须与 reserveLuaScript 中的声明一一对应。
	keys := []string{
		acctKey(tenantID),
		fmt.Sprintf("quota:%s:rpm:%d", tenantID, curMin),
		fmt.Sprintf("quota:%s:rpm:%d", tenantID, prevMin),
		fmt.Sprintf("quota:%s:tpm:%d", tenantID, curMin),
		fmt.Sprintf("quota:%s:tpm:%d", tenantID, prevMin),
		reqKey(tenantID, requestID), pendingKey(tenantID), usageStream,
	}
	res, err := m.reserveSha.Run(ctx, m.rdb, keys, reserveTokens, secInMin, now.UnixMilli(), requestID, maxBacklog).Slice()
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

// Settle 原子地按 actualTokens 结算预扣额度，多退少补。
// 负值在入口被夹到 0，防止异常上游计数反向增加租户余额。
func (m *RedisMeter) Settle(ctx context.Context, tenantID, requestID string, actualTokens int64) (SettleResult, error) {
	return m.SettleWithUsage(ctx, tenantID, requestID, actualTokens, nil)
}

// 预扣响应丢失且未转发时，rec 为 nil，仅释放冻结额度。
func (m *RedisMeter) SettleWithUsage(ctx context.Context, tenantID, requestID string, actualTokens int64, rec *UsageRecord) (SettleResult, error) {
	return m.settle(ctx, tenantID, requestID, actualTokens, rec, nil)
}

// ReleaseUnforwarded 仅用于已确认未发往上游的请求。时间戳来自待结算索引。
func (m *RedisMeter) ReleaseUnforwarded(ctx context.Context, tenantID, requestID string, reservedAtMS int64) (SettleResult, error) {
	return m.settle(ctx, tenantID, requestID, 0, nil, &reservedAtMS)
}

func (m *RedisMeter) settle(ctx context.Context, tenantID, requestID string, actualTokens int64, rec *UsageRecord, reservedAtMS *int64) (SettleResult, error) {
	var payload string
	if rec != nil {
		if rec.TenantID != tenantID || rec.RequestID != requestID || int64(rec.TotalTokens) != actualTokens {
			return SettleResult{}, fmt.Errorf("usage does not match reservation")
		}
		data, err := json.Marshal(rec)
		if err != nil {
			return SettleResult{}, err
		}
		payload = string(data)
	}
	if actualTokens < 0 {
		actualTokens = 0
	}
	keys := []string{acctKey(tenantID), reqKey(tenantID, requestID), pendingKey(tenantID), usageStream}
	args := []any{actualTokens, requestID, payload}
	if reservedAtMS != nil {
		args = append(args, *reservedAtMS)
	}
	res, err := m.settleSha.Run(ctx, m.rdb, keys, args...).Slice()
	if err != nil {
		return SettleResult{}, err
	}
	var charged int64
	if len(res) >= 6 {
		charged = toInt64(res[5])
	}
	return SettleResult{
		Recorded: rec != nil && (toInt64(res[0]) == 1 || (len(res) == 7 && toInt64(res[6]) == 1)),
		Charged:  charged,
		Settled:  toInt64(res[0]) == 1,
		Reason:   fmt.Sprint(res[1]),
		Balance:  toInt64(res[2]),
		Frozen:   toInt64(res[3]),
		Used:     toInt64(res[4]),
	}, nil
}

// GetBalance 从 Redis 读取租户当前的可用、冻结与已用 token 计数。
// 用一次 HMGET 取回全部字段，避免多次往返产生不一致快照。
func (m *RedisMeter) GetBalance(ctx context.Context, tenantID string) (QuotaBalance, error) {
	vals, err := m.rdb.HMGet(ctx, acctKey(tenantID), "balance", "frozen", "used").Result()
	if err != nil {
		return QuotaBalance{}, err
	}
	var b QuotaBalance
	for i, dst := range []*int64{&b.Balance, &b.Frozen, &b.Used} {
		n, err := strconv.ParseInt(fmt.Sprint(vals[i]), 10, 64)
		if err != nil || n < 0 {
			return QuotaBalance{}, fmt.Errorf("invalid account field %d for tenant %q", i, tenantID)
		}
		*dst = n
	}
	return b, nil
}

// toInt64 把 Lua 返回的 dynamic 值（数字或字符串）统一转成 int64。
// 无法解析时返回 0，避免脚本返回值类型变化导致调用方 panic。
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
