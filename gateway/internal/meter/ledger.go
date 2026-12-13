// Package meter 实现网关的计量与计费（FinOps）能力：
// RedisMeter 负责租户配额的原子预扣/结算与 RPM/TPM 滑动窗口限流；
// Ledger 负责 PostgreSQL 侧的成本定价、租户配额缓存与账单流水异步落库。
package meter

import (
	"context"
	"log"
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
	RequestID        string
	TenantID         string
	Model            string
	TargetSlot       string
	GPUModel         string
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
	ChargedTokens    *int64 // nil 表示扣款未确认，不能写成零。
	SettlementState  string
	TTFTMs           float64
	TotalLatencyMs   float64
	Disconnected     bool
	StatusCode       int
}

// Ledger 管理 PostgreSQL 元数据缓存与异步 FinOps 账单写入。
// mu 保护 byKey / pricing 两张只读高命中的内存缓存；queue 是背压有界的写入队列。
type Ledger struct {
	pool    *pgxpool.Pool
	meter   *RedisMeter
	mu      sync.RWMutex
	byKey   map[string]TenantQuota
	pricing map[string]GPUPricing
	queue   chan UsageRecord
}

// NewLedger 连接 PostgreSQL、预热定价与租户缓存到内存并把配额写入 Redis，
// 同时创建异步写账本所需的缓冲队列。任一步失败都会关闭已建立的连接并返回错误。
func NewLedger(ctx context.Context, dsn string, redisMeter *RedisMeter) (*Ledger, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	// 旧实例须先执行 deploy/migrations/001_usage_settlement.sql，避免上线后整批写入失败。
	if _, err := pool.Exec(ctx, "SELECT charged_tokens, settlement_state FROM usage_records LIMIT 0"); err != nil {
		pool.Close()
		return nil, err
	}
	l := &Ledger{
		pool:    pool,
		meter:   redisMeter,
		byKey:   make(map[string]TenantQuota),
		pricing: make(map[string]GPUPricing),
		queue:   make(chan UsageRecord, 4096),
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

	// 整体替换而非逐条更新，避免读到加载过程中的中间状态。
	l.mu.Lock()
	l.pricing = pricing
	l.byKey = byKey
	l.mu.Unlock()
	return nil
}

// LookupTenant 按 API key 解析租户：先读内存缓存，未命中时回源 PostgreSQL 并回填。
// 这是典型的 read-through 缓存，热点租户不会每次请求都访问数据库。
func (l *Ledger) LookupTenant(ctx context.Context, apiKey string) (TenantQuota, bool) {
	l.mu.RLock()
	t, ok := l.byKey[apiKey]
	l.mu.RUnlock()
	if ok {
		return t, true
	}

	var loaded TenantQuota
	err := l.pool.QueryRow(ctx,
		`SELECT tenant_id, api_key, rpm_limit, tpm_limit, balance_tokens, frozen_tokens, total_used_tokens FROM tenant_quotas WHERE api_key = $1`,
		apiKey,
	).Scan(&loaded.TenantID, &loaded.APIKey, &loaded.RPMLimit, &loaded.TPMLimit, &loaded.BalanceTokens, &loaded.FrozenTokens, &loaded.TotalUsedTokens)
	if err != nil {
		return TenantQuota{}, false
	}
	// 缓存回填失败不影响本次鉴权：Reserve 若发现 Redis 未初始化会给出明确拒绝。
	_ = l.meter.EnsureTenant(ctx, loaded.TenantID, loaded.RPMLimit, loaded.TPMLimit, loaded.BalanceTokens)
	l.mu.Lock()
	l.byKey[loaded.APIKey] = loaded
	l.mu.Unlock()
	return loaded, true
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
// 未知 GPU 型号回落到一组保守默认单价，确保账单记录不中断。
func (l *Ledger) ComputeCostUSD(gpuModel string, promptTokens, completionTokens int) float64 {
	l.mu.RLock()
	p, ok := l.pricing[gpuModel]
	l.mu.RUnlock()
	if !ok {
		p = GPUPricing{InputPricePer1M: 0.20, OutputPricePer1M: 0.60}
	}
	return (float64(promptTokens)*p.InputPricePer1M + float64(completionTokens)*p.OutputPricePer1M) / 1_000_000.0
}

// Enqueue 把用量记录提交给异步批量写库协程。
// 队列满时直接丢弃并记录日志：宁可损失明细，也不让计量写入阻塞在线推理请求。
func (l *Ledger) Enqueue(rec UsageRecord) {
	select {
	case l.queue <- rec:
	default:
		log.Printf("ledger queue full, dropping usage record %s", rec.RequestID)
	}
}

// RunFlushLoop 持续消费队列：积满 64 条或每 200ms 触发一次批量写入，
// 同时把 Redis 中的最新余额同步回 PostgreSQL。
// ctx 取消时会先排空队列再退出，尽量不丢失已受理请求的账单。
func (l *Ledger) RunFlushLoop(ctx context.Context) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	batch := make([]UsageRecord, 0, 64)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		// 使用独立 context 而非请求的 ctx，避免上游取消导致落库中途失败。
		fCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := l.flushBatch(fCtx, batch); err != nil {
			log.Printf("ledger flushBatch error: %v", err)
		}
		cancel()
		batch = batch[:0]
	}

	for {
		select {
		case <-ctx.Done():
			// 关闭阶段非阻塞排空队列：能取到的都落库，取空后立即退出。
			for {
				select {
				case rec := <-l.queue:
					batch = append(batch, rec)
					if len(batch) >= 64 {
						flush()
					}
				default:
					flush()
					return
				}
			}
		case rec := <-l.queue:
			batch = append(batch, rec)
			if len(batch) >= 64 {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// flushBatch 在一个事务内批量写入 usage_records 并同步租户余额。
// 插入使用 ON CONFLICT (request_id) DO NOTHING 保证重试/重复结算的幂等性；
// 余额以 Redis 为准，因此账本只做镜像更新而非本地累加。
func (l *Ledger) flushBatch(ctx context.Context, batch []UsageRecord) error {
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	pgBatch := &pgx.Batch{}
	tenants := make(map[string]struct{})
	for _, r := range batch {
		tenants[r.TenantID] = struct{}{}
		cost := l.ComputeCostUSD(r.GPUModel, r.PromptTokens, r.CompletionTokens)
		pgBatch.Queue(`
			INSERT INTO usage_records (
				request_id, tenant_id, model, target_slot, gpu_model,
				prompt_tokens, completion_tokens, total_tokens, cost_usd,
				ttft_ms, total_latency_ms, disconnected, status_code, charged_tokens, settlement_state
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
			ON CONFLICT (request_id) DO NOTHING
		`, r.RequestID, r.TenantID, r.Model, r.TargetSlot, r.GPUModel,
			r.PromptTokens, r.CompletionTokens, r.TotalTokens, cost,
			r.TTFTMs, r.TotalLatencyMs, r.Disconnected, r.StatusCode, r.ChargedTokens, r.SettlementState)
	}

	// 同一批内按租户去重，每个租户只同步一次余额。
	for tenantID := range tenants {
		bal, err := l.meter.GetBalance(ctx, tenantID)
		if err == nil {
			pgBatch.Queue(`
				UPDATE tenant_quotas
				SET balance_tokens = $2, frozen_tokens = $3, total_used_tokens = $4, updated_at = NOW()
				WHERE tenant_id = $1
			`, tenantID, bal.Balance, bal.Frozen, bal.Used)
		}
	}

	br := tx.SendBatch(ctx, pgBatch)
	for i := 0; i < pgBatch.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return err
		}
	}
	if err := br.Close(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
