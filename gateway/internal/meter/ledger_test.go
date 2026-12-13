package meter

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestComputeCostUSD(t *testing.T) {
	l := &Ledger{
		pricing: map[string]GPUPricing{
			"MetaX-C500-64G": {
				GPUModel:         "MetaX-C500-64G",
				InputPricePer1M:  0.15,
				OutputPricePer1M: 0.45,
			},
		},
	}

	gotKnown := l.ComputeCostUSD("MetaX-C500-64G", 1000, 2000)
	wantKnown := (1000.0*0.15 + 2000.0*0.45) / 1_000_000.0
	if math.Abs(gotKnown-wantKnown) > 1e-12 {
		t.Fatalf("ComputeCostUSD known = %v, want %v", gotKnown, wantKnown)
	}

	// Unknown GPU falls back to conservative default (0.20 in / 0.60 out per 1M).
	gotFallback := l.ComputeCostUSD("Unknown-GPU", 1000, 2000)
	wantFallback := (1000.0*0.20 + 2000.0*0.60) / 1_000_000.0
	if math.Abs(gotFallback-wantFallback) > 1e-12 {
		t.Fatalf("ComputeCostUSD fallback = %v, want %v", gotFallback, wantFallback)
	}
}

func TestLookupTenantCacheHit(t *testing.T) {
	want := TenantQuota{
		TenantID:      "t-cache",
		APIKey:        "sk-cache",
		RPMLimit:      120,
		TPMLimit:      50000,
		BalanceTokens: 100000,
	}
	l := &Ledger{
		byKey: map[string]TenantQuota{"sk-cache": want},
	}

	got, ok, err := l.LookupTenant(context.Background(), "sk-cache")
	if !ok || err != nil {
		t.Fatal("expected cache hit for sk-cache")
	}
	if got.TenantID != want.TenantID || got.BalanceTokens != want.BalanceTokens {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestOutboxSurvivesRestartAndLostAck(t *testing.T) {
	m, db, _ := newTestMeter(t)
	ctx := context.Background()
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "req", 90)
	r := UsageRecord{TenantID: "t", RequestID: "req", TotalTokens: 110, CostUSD: 0.5}
	for i := 0; i < 2; i++ {
		result, err := m.SettleWithUsage(ctx, "t", "req", 110, &r)
		if err != nil || !result.Recorded || result.Settled != (i == 0) {
			t.Fatal(result, err)
		}
	}
	assertBalance(t, m, "t", QuotaBalance{Used: 100})
	l := &Ledger{meter: m}
	fail := errors.New("database unavailable")
	if _, err := l.flushPending(ctx, func(context.Context, []UsageRecord) error { return fail }); !errors.Is(err, fail) {
		t.Fatal(err)
	}
	l = &Ledger{meter: NewRedisMeter(db)}
	committed := map[string]int{}
	write := func(_ context.Context, b []UsageRecord) error {
		if len(b) != 1 || b[0].SettlementState != "SETTLED" || b[0].ChargedTokens == nil || *b[0].ChargedTokens != 100 || b[0].CostUSD != 0.5 {
			t.Fatalf("batch: %+v", b)
		}
		committed[b[0].RequestID]++
		return nil
	}
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, err := l.flushPending(attempt, func(c context.Context, b []UsageRecord) error { cancel(); return write(c, b) }); err == nil {
		t.Fatal("expected failed acknowledgement")
	}
	if n, err := l.flushPending(ctx, write); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if n, err := l.flushPending(ctx, write); err != nil || n != 0 || committed["req"] != 2 {
		t.Fatal(n, err, committed)
	}
	assertBalance(t, m, "t", QuotaBalance{Used: 100})
}

func TestOutboxBackpressureAllowsInflight(t *testing.T) {
	m, db, _ := newTestMeter(t)
	ctx := context.Background()
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "inflight", 20)
	pipe := db.Pipeline()
	for i := 0; i < maxBacklog; i++ {
		pipe.XAdd(ctx, &redis.XAddArgs{Stream: usageStream, Values: map[string]any{"usage": "{}"}})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	if r := mustReserve(t, m, "t", "next", 20); r.Allowed || r.Reason != "LEDGER_BACKLOG" {
		t.Fatal(r)
	}
	r := UsageRecord{TenantID: "t", RequestID: "inflight", TotalTokens: 10}
	if res, err := m.SettleWithUsage(ctx, "t", "inflight", 10, &r); err != nil || !res.Settled {
		t.Fatal(res, err)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 90, Used: 10})
	if n, err := db.XLen(ctx, usageStream).Result(); err != nil || n != maxBacklog+1 {
		t.Fatal(n, err)
	}
}

func TestOutboxFallbackAndInvalidAccount(t *testing.T) {
	m, _, _ := newTestMeter(t)
	l := &Ledger{meter: m}
	ctx := context.Background()
	if _, err := m.GetBalance(ctx, "absent"); err == nil {
		t.Fatal("missing account mirrored as zeros")
	}
	if err := l.Enqueue(UsageRecord{TenantID: "t", RequestID: "unknown", SettlementState: "UNKNOWN"}); err != nil {
		t.Fatal(err)
	}
	n, err := l.flushPending(ctx, func(_ context.Context, b []UsageRecord) error {
		if b[0].ChargedTokens != nil || b[0].SettlementState != "UNKNOWN" {
			t.Fatal(b)
		}
		return nil
	})
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
}

func TestRunFlushLoopExitsOnCancelWhenEmpty(t *testing.T) {
	m, _, _ := newTestMeter(t)
	l := &Ledger{meter: m}
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan struct{})
	go func() {
		l.RunFlushLoop(ctx)
		close(exited)
	}()

	cancel()
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("RunFlushLoop did not exit on context cancel")
	}
}

func TestComputeCostUSDConcurrentReads(t *testing.T) {
	l := &Ledger{
		pricing: map[string]GPUPricing{
			"MetaX-C500-64G":  {GPUModel: "MetaX-C500-64G", InputPricePer1M: 0.15, OutputPricePer1M: 0.45},
			"NVIDIA-A100-80G": {GPUModel: "NVIDIA-A100-80G", InputPricePer1M: 0.30, OutputPricePer1M: 0.90},
		},
		byKey: map[string]TenantQuota{
			"sk-1": {TenantID: "t1", APIKey: "sk-1", BalanceTokens: 1000},
		},
	}

	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if c := l.ComputeCostUSD("MetaX-C500-64G", 100, 200); c <= 0 {
					t.Errorf("unexpected non-positive cost: %v", c)
				}
				if q, ok, err := l.LookupTenant(context.Background(), "sk-1"); err != nil || !ok || q.TenantID != "t1" {
					t.Errorf("unexpected LookupTenant result: ok=%v q=%+v", ok, q)
				}
			}
		}()
	}
	wg.Wait()
}

func TestStreamTypeErrorDoesNotPartiallySettle(t *testing.T) {
	m, db, _ := newTestMeter(t)
	ctx := context.Background()
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "r", 40)
	if err := db.Set(ctx, usageStream, "wrong type", 0).Err(); err != nil {
		t.Fatal(err)
	}
	rec := UsageRecord{TenantID: "t", RequestID: "r", TotalTokens: 10}
	if _, err := m.SettleWithUsage(ctx, "t", "r", 10, &rec); err == nil {
		t.Fatal("expected wrong stream type")
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 60, Frozen: 40})
}

func TestLegacySettlementNeedsLedgerFallback(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "r", 40)
	mustSettle(t, m, "t", "r", 10)
	rec := UsageRecord{TenantID: "t", RequestID: "r", TotalTokens: 10}
	r, err := m.SettleWithUsage(context.Background(), "t", "r", 10, &rec)
	if err != nil || r.Recorded || r.Reason != "ALREADY_SETTLED" {
		t.Fatal(r, err)
	}
}
