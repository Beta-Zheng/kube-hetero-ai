package meter

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"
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

	got, ok := l.LookupTenant(context.Background(), "sk-cache")
	if !ok {
		t.Fatal("expected cache hit for sk-cache")
	}
	if got.TenantID != want.TenantID || got.BalanceTokens != want.BalanceTokens {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestEnqueueBackpressureDropsWhenFull(t *testing.T) {
	l := &Ledger{
		queue: make(chan UsageRecord, 2),
	}
	l.Enqueue(UsageRecord{RequestID: "req-1"})
	l.Enqueue(UsageRecord{RequestID: "req-2"})

	done := make(chan struct{})
	go func() {
		// Queue is full; Enqueue must drop non-blockingly rather than stall inference.
		l.Enqueue(UsageRecord{RequestID: "req-3"})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Enqueue blocked when queue was full")
	}
	if len(l.queue) != 2 {
		t.Fatalf("queue len = %d, want 2", len(l.queue))
	}
}

func TestRunFlushLoopExitsOnCancelWhenEmpty(t *testing.T) {
	l := &Ledger{
		queue: make(chan UsageRecord, 8),
	}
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
				if q, ok := l.LookupTenant(context.Background(), "sk-1"); !ok || q.TenantID != "t1" {
					t.Errorf("unexpected LookupTenant result: ok=%v q=%+v", ok, q)
				}
			}
		}()
	}
	wg.Wait()
}
