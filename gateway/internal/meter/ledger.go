package meter

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TenantQuota mirrors a row in tenant_quotas.
type TenantQuota struct {
	TenantID        string `json:"tenant_id"`
	APIKey          string `json:"api_key"`
	RPMLimit        int    `json:"rpm_limit"`
	TPMLimit        int    `json:"tpm_limit"`
	BalanceTokens   int64  `json:"balance_tokens"`
	FrozenTokens    int64  `json:"frozen_tokens"`
	TotalUsedTokens int64  `json:"total_used_tokens"`
}

// GPUPricing mirrors a row in gpu_pricing.
type GPUPricing struct {
	GPUModel          string
	Vendor            string
	Region            string
	VRAMGB            int
	HourlyPriceUSD    float64
	InputPricePer1M   float64
	OutputPricePer1M  float64
}

// UsageRecord represents one completed or disconnected inference transaction.
type UsageRecord struct {
	RequestID        string
	TenantID         string
	Model            string
	TargetSlot       string
	GPUModel         string
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
	TTFTMs           float64
	TotalLatencyMs   float64
	Disconnected     bool
	StatusCode       int
}

// Ledger manages PostgreSQL metadata caches and asynchronous FinOps billing writes.
type Ledger struct {
	pool    *pgxpool.Pool
	meter   *RedisMeter
	mu      sync.RWMutex
	byKey   map[string]TenantQuota
	pricing map[string]GPUPricing
	queue   chan UsageRecord
}

// NewLedger connects to PostgreSQL, warms caches into Redis, and prepares async billing.
func NewLedger(ctx context.Context, dsn string, redisMeter *RedisMeter) (*Ledger, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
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

// Close closes the underlying PostgreSQL connection pool.
func (l *Ledger) Close() {
	l.pool.Close()
}

// ReloadMetadata loads gpu_pricing and tenant_quotas from PostgreSQL and seeds Redis.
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

	l.mu.Lock()
	l.pricing = pricing
	l.byKey = byKey
	l.mu.Unlock()
	return nil
}

// LookupTenant resolves an API key from the in-memory cache, refreshing from PostgreSQL on miss.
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
	_ = l.meter.EnsureTenant(ctx, loaded.TenantID, loaded.RPMLimit, loaded.TPMLimit, loaded.BalanceTokens)
	l.mu.Lock()
	l.byKey[loaded.APIKey] = loaded
	l.mu.Unlock()
	return loaded, true
}

// UpsertTenantQuota creates or resets a tenant quota in both PostgreSQL and Redis.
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

// ComputeCostUSD calculates FinOps cost in USD based on gpu_pricing.
func (l *Ledger) ComputeCostUSD(gpuModel string, promptTokens, completionTokens int) float64 {
	l.mu.RLock()
	p, ok := l.pricing[gpuModel]
	l.mu.RUnlock()
	if !ok {
		p = GPUPricing{InputPricePer1M: 0.20, OutputPricePer1M: 0.60}
	}
	return (float64(promptTokens)*p.InputPricePer1M + float64(completionTokens)*p.OutputPricePer1M) / 1_000_000.0
}

// Enqueue submits a usage record to the async PostgreSQL batch writer.
func (l *Ledger) Enqueue(rec UsageRecord) {
	select {
	case l.queue <- rec:
	default:
		log.Printf("ledger queue full, dropping usage record %s", rec.RequestID)
	}
}

// RunFlushLoop batches usage_records inserts and syncs Redis balances to PostgreSQL.
func (l *Ledger) RunFlushLoop(ctx context.Context) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	batch := make([]UsageRecord, 0, 64)
	flush := func() {
		if len(batch) == 0 {
			return
		}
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
				ttft_ms, total_latency_ms, disconnected, status_code
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
			ON CONFLICT (request_id) DO NOTHING
		`, r.RequestID, r.TenantID, r.Model, r.TargetSlot, r.GPUModel,
			r.PromptTokens, r.CompletionTokens, r.TotalTokens, cost,
			r.TTFTMs, r.TotalLatencyMs, r.Disconnected, r.StatusCode)
	}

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
