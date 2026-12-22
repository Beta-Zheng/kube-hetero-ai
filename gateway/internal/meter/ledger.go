// Package meter 实现网关的计量与计费（FinOps）能力：
// RedisMeter 负责租户配额的原子预扣/结算与 RPM/TPM 滑动窗口限流；
// Ledger 负责 缓存单价与租户配额，并将账单批量写入 PostgreSQL。
package meter

import (
	"context"
	"errors"
	"github.com/charm/kube-hetero-ai/gateway/internal/timing"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TenantQuota 对应 PostgreSQL 表 tenant_quotas 中的一行。
// Balance/Frozen/Used 分别表示可用、冻结与已用 token；Frozen 是预扣后尚未结算的额度。
type TenantQuota struct {
	TenantID        string `json:"tenant_id"`
	APIKey          string `json:"api_key"`
	RPMLimit        int    `json:"rpm_limit"`
	TPMLimit        int    `json:"tpm_limit"`
	BalanceTokens   int64  `json:"balance_tokens"`
	FrozenTokens    int64  `json:"frozen_tokens"`
	TotalUsedTokens int64  `json:"total_used_tokens"`
}

// GPUPricing 对应 PostgreSQL 表 gpu_pricing 中的一行，按 GPU 型号索引。
// InputPricePer1M / OutputPricePer1M 为每百万 token 的输入/输出单价（美元）。
type GPUPricing struct {
	GPUModel         string
	Vendor           string
	Region           string
	VRAMGB           int
	HourlyPriceUSD   float64
	InputPricePer1M  float64
	OutputPricePer1M float64
}

// UsageRecord 表示一次已完成的推理事务，也覆盖客户端提前断连的场景。
// Disconnected 为 true 时，SSE 流中统计到的用量可能不完整，结算侧据此采用估算值。
type UsageRecord struct {
	RequestID                string
	TenantID                 string
	Model                    string
	TargetNode               string
	GPUModel                 string
	PromptTokens             int
	CompletionTokens         int
	TotalTokens              int
	CostUSD                  float64
	ChargedTokens            *int64 // nil 表示扣款未确认，不能写成零。
	SettlementState          string
	UsageSource              string
	UpstreamPromptTokens     *int
	UpstreamCompletionTokens *int
	TTFTMs                   float64
	TotalLatencyMs           float64
	Disconnected             bool
	StatusCode               int
}

// Ledger 管理 PostgreSQL 元数据缓存与异步 FinOps 账单写入。
// 读写 byKey 和 pricing 时必须持有 mu。
type Ledger struct {
	pool    *pgxpool.Pool
	meter   *RedisMeter
	mu      sync.RWMutex
	byKey   map[string]TenantQuota
	pricing map[string]GPUPricing
}

// NewLedger 连接 PostgreSQL、预热定价与租户缓存到内存并把配额写入 Redis，
// 任一步失败都会关闭已建立的连接并返回错误。
func NewLedger(ctx context.Context, dsn string, redisMeter *RedisMeter) (*Ledger, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	// 旧实例须先执行 deploy/migrations/ 下的迁移脚本，避免上线后整批写入失败。
	if _, err := pool.Exec(ctx, "SELECT target_node, charged_tokens, settlement_state, usage_source, upstream_prompt_tokens, upstream_completion_tokens FROM usage_records LIMIT 0"); err != nil {
		pool.Close()
		return nil, err
	}
	l := &Ledger{
		pool:    pool,
		meter:   redisMeter,
		byKey:   make(map[string]TenantQuota),
		pricing: make(map[string]GPUPricing),
	}
	if err := l.ReloadMetadata(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return l, nil
}

// Close 关闭底层 PostgreSQL 连接池。
func (l *Ledger) Close() {
	l.pool.Close()
}

// ReloadMetadata 从 PostgreSQL 重新加载 gpu_pricing 与 tenant_quotas，
// 并把租户配额同步到 Redis。数据先读入临时 map，最后一次性替换缓存，
// 以尽量缩短写锁持有时间；EnsureTenant 使用 HSETNX，不会覆盖 Redis 中的实时余额。
func (l *Ledger) ReloadMetadata(ctx context.Context) error {
	pRows, err := l.pool.Query(ctx, `SELECT gpu_model, vendor, region, vram_gb, hourly_price_usd::float8, input_price_per_1m::float8, output_price_per_1m::float8 FROM gpu_pricing`)
	if err != nil {
		return err
	}
	defer pRows.Close()

	pricing := make(map[string]GPUPricing)
	for pRows.Next() {
		var p GPUPricing
		if err := pRows.Scan(&p.GPUModel, &p.Vendor, &p.Region, &p.VRAMGB, &p.HourlyPriceUSD, &p.InputPricePer1M, &p.OutputPricePer1M); err != nil {
			return err
		}
		pricing[p.GPUModel] = p
	}

	if err := pRows.Err(); err != nil {
		return err
	}
	tRows, err := l.pool.Query(ctx, `SELECT tenant_id, api_key, rpm_limit, tpm_limit, balance_tokens, frozen_tokens, total_used_tokens FROM tenant_quotas`)
	if err != nil {
		return err
	}
	defer tRows.Close()

	byKey := make(map[string]TenantQuota)
	for tRows.Next() {
		var t TenantQuota
		if err := tRows.Scan(&t.TenantID, &t.APIKey, &t.RPMLimit, &t.TPMLimit, &t.BalanceTokens, &t.FrozenTokens, &t.TotalUsedTokens); err != nil {
			return err
		}
		byKey[t.APIKey] = t
		if err := l.meter.EnsureTenant(ctx, t.TenantID, t.RPMLimit, t.TPMLimit, t.BalanceTokens); err != nil {
			return err
		}
	}

	if err := tRows.Err(); err != nil {
		return err
	}
	// 整体替换而非逐条更新，避免读到加载过程中的中间状态。
	l.mu.Lock()
	l.pricing = pricing
	l.byKey = byKey
	l.mu.Unlock()
	return nil
}

// 租户缓存未命中时查询 PostgreSQL。查询失败与密钥不存在分别返回错误和空结果。
func (l *Ledger) LookupTenant(ctx context.Context, apiKey string) (TenantQuota, bool, error) {
	l.mu.RLock()
	t, ok := l.byKey[apiKey]
	l.mu.RUnlock()
	if ok {
		return t, true, nil
	}

	var loaded TenantQuota
	err := l.pool.QueryRow(ctx,
		`SELECT tenant_id, api_key, rpm_limit, tpm_limit, balance_tokens, frozen_tokens, total_used_tokens FROM tenant_quotas WHERE api_key = $1`,
		apiKey,
	).Scan(&loaded.TenantID, &loaded.APIKey, &loaded.RPMLimit, &loaded.TPMLimit, &loaded.BalanceTokens, &loaded.FrozenTokens, &loaded.TotalUsedTokens)
	if errors.Is(err, pgx.ErrNoRows) {
		return TenantQuota{}, false, nil
	}
	if err != nil {
		return TenantQuota{}, false, err
	}
	if err := l.meter.EnsureTenant(ctx, loaded.TenantID, loaded.RPMLimit, loaded.TPMLimit, loaded.BalanceTokens); err != nil {
		return TenantQuota{}, false, err
	}
	l.mu.Lock()
	l.byKey[loaded.APIKey] = loaded
	l.mu.Unlock()
	return loaded, true, nil
}

// UpsertTenantQuota 新建或重置租户配额，依次更新 PostgreSQL、Redis 与内存缓存。
// 冲突时把 frozen/total_used 归零，相当于一次配额重置，而非累加。
func (l *Ledger) UpsertTenantQuota(ctx context.Context, q TenantQuota) error {
	_, err := l.pool.Exec(ctx, `
		INSERT INTO tenant_quotas (tenant_id, api_key, rpm_limit, tpm_limit, balance_tokens, frozen_tokens, total_used_tokens, updated_at)
		VALUES ($1, $2, $3, $4, $5, 0, 0, NOW())
		ON CONFLICT (tenant_id) DO UPDATE SET
			api_key = EXCLUDED.api_key,
			rpm_limit = EXCLUDED.rpm_limit,
			tpm_limit = EXCLUDED.tpm_limit,
			balance_tokens = EXCLUDED.balance_tokens,
			frozen_tokens = 0,
			total_used_tokens = 0,
			updated_at = NOW()
	`, q.TenantID, q.APIKey, q.RPMLimit, q.TPMLimit, q.BalanceTokens)
	if err != nil {
		return err
	}
	if err := l.meter.ResetTenant(ctx, q.TenantID, q.RPMLimit, q.TPMLimit, q.BalanceTokens); err != nil {
		return err
	}
	l.mu.Lock()
	l.byKey[q.APIKey] = q
	l.mu.Unlock()
	return nil
}

// ComputeCostUSD 按 gpu_pricing 计算单次请求的 FinOps 成本（美元）。
// 未配置单价时，每百万输入和输出 Token 分别按 0.20 和 0.60 美元估算。
func (l *Ledger) ComputeCostUSD(gpuModel string, promptTokens, completionTokens int) float64 {
	l.mu.RLock()
	p, ok := l.pricing[gpuModel]
	l.mu.RUnlock()
	if !ok {
		p = GPUPricing{InputPricePer1M: 0.20, OutputPricePer1M: 0.60}
	}
	return (float64(promptTokens)*p.InputPricePer1M + float64(completionTokens)*p.OutputPricePer1M) / 1_000_000.0
}

// flushBatch 在一个事务内批量写入 usage_records 并同步租户余额。
// 插入使用请求 ID 去重，允许已确认扣款覆盖未知状态；
// 余额以 Redis 为准，因此账本只做镜像更新而非本地累加。
func (l *Ledger) flushBatch(ctx context.Context, batch []UsageRecord) error {
	defer timing.LedgerFlush.Since(time.Now())
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	pgBatch := &pgx.Batch{}
	tenants := make(map[string]struct{})
	for _, r := range batch {
		tenants[r.TenantID] = struct{}{}
		pgBatch.Queue(`
			INSERT INTO usage_records (
				request_id, tenant_id, model, target_node, gpu_model,
				prompt_tokens, completion_tokens, total_tokens, cost_usd,
				ttft_ms, total_latency_ms, disconnected, status_code, charged_tokens, settlement_state,
				usage_source, upstream_prompt_tokens, upstream_completion_tokens
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,NULLIF($16::text,''),$17,$18)
			ON CONFLICT (request_id) DO UPDATE
            SET charged_tokens=EXCLUDED.charged_tokens, settlement_state=EXCLUDED.settlement_state
            WHERE usage_records.settlement_state IS DISTINCT FROM 'SETTLED'
              AND EXCLUDED.settlement_state='SETTLED' AND usage_records.tenant_id=EXCLUDED.tenant_id
		`, r.RequestID, r.TenantID, r.Model, r.TargetNode, r.GPUModel,
			r.PromptTokens, r.CompletionTokens, r.TotalTokens, r.CostUSD,
			r.TTFTMs, r.TotalLatencyMs, r.Disconnected, r.StatusCode, r.ChargedTokens, r.SettlementState,
			r.UsageSource, r.UpstreamPromptTokens, r.UpstreamCompletionTokens)
	}

	// 同一批内按租户去重，每个租户只同步一次余额。
	// 多副本先按固定顺序锁定租户行再读 Redis，避免旧快照后提交。
	ids := make([]string, 0, len(tenants))
	for id := range tenants {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, tenantID := range ids {
		var locked string
		if err := tx.QueryRow(ctx, "SELECT tenant_id FROM tenant_quotas WHERE tenant_id=$1 FOR UPDATE", tenantID).Scan(&locked); err != nil {
			return err
		}
		bal, err := l.meter.GetBalance(ctx, tenantID)
		if err != nil {
			return err
		}
		pgBatch.Queue(`
				UPDATE tenant_quotas
				SET balance_tokens = $2, frozen_tokens = $3, total_used_tokens = $4, updated_at = NOW()
				WHERE tenant_id = $1
			`, tenantID, bal.Balance, bal.Frozen, bal.Used)
	}

	br := tx.SendBatch(ctx, pgBatch)
	for i := 0; i < pgBatch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			if i < len(batch) {
				err = errors.Join(errUsageInsert, err)
			}
			return errors.Join(err, br.Close())
		}
	}
	if err := br.Close(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
