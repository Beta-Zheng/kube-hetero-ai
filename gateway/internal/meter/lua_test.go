package meter

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestMeter spins up an in-process Redis (miniredis, Lua-capable) and a meter bound to it.
func newTestMeter(t *testing.T) (*RedisMeter, *redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return NewRedisMeter(rdb), rdb, mr
}

func mustEnsureTenant(t *testing.T, m *RedisMeter, tenant string, rpm, tpm int, balance int64) {
	t.Helper()
	if err := m.EnsureTenant(context.Background(), tenant, rpm, tpm, balance); err != nil {
		t.Fatalf("EnsureTenant: %v", err)
	}
}

func mustReserve(t *testing.T, m *RedisMeter, tenant, reqID string, tokens int64) ReserveResult {
	t.Helper()
	res, err := m.Reserve(context.Background(), tenant, reqID, tokens)
	if err != nil {
		t.Fatalf("Reserve(%s): %v", reqID, err)
	}
	return res
}

func mustSettle(t *testing.T, m *RedisMeter, tenant, reqID string, actual int64) SettleResult {
	t.Helper()
	res, err := m.Settle(context.Background(), tenant, reqID, actual)
	if err != nil {
		t.Fatalf("Settle(%s): %v", reqID, err)
	}
	return res
}

func mustBalance(t *testing.T, m *RedisMeter, tenant string) QuotaBalance {
	t.Helper()
	b, err := m.GetBalance(context.Background(), tenant)
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	return b
}

func assertBalance(t *testing.T, m *RedisMeter, tenant string, want QuotaBalance) {
	t.Helper()
	got := mustBalance(t, m, tenant)
	if got != want {
		t.Fatalf("tenant %s balance = %+v, want %+v", tenant, got, want)
	}
}

func TestReserveRejectsUninitializedTenant(t *testing.T) {
	m, _, _ := newTestMeter(t)
	res := mustReserve(t, m, "ghost", "req-x", 100)
	if res.Allowed || res.Reason != "TENANT_NOT_INITIALIZED" {
		t.Fatalf("expected TENANT_NOT_INITIALIZED, got %+v", res)
	}
}

func TestConcurrentReserveNeverOversellsBalance(t *testing.T) {
	m, _, _ := newTestMeter(t)
	const (
		tenant  = "t-burst"
		balance = int64(1500)
		workers = 50
		perReq  = int64(100)
	)
	mustEnsureTenant(t, m, tenant, 0, 0, balance)

	var wg sync.WaitGroup
	var allowed atomic.Int64
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := m.Reserve(context.Background(), tenant, fmt.Sprintf("req-%d", i), perReq)
			if err != nil {
				t.Errorf("Reserve req-%d: %v", i, err)
				return
			}
			if res.Allowed {
				allowed.Add(perReq)
			} else if res.Reason != "INSUFFICIENT_QUOTA" {
				t.Errorf("unexpected reject reason %q", res.Reason)
			}
		}(i)
	}
	wg.Wait()

	if allowed.Load() != balance {
		t.Fatalf("reserved %d tokens, want exactly %d", allowed.Load(), balance)
	}
	assertBalance(t, m, tenant, QuotaBalance{Frozen: balance})
}

func TestSettleRefundsUnusedReservation(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	if res := mustReserve(t, m, "t", "req-1", 100); !res.Allowed {
		t.Fatalf("reserve rejected: %+v", res)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 0, Frozen: 100})

	set := mustSettle(t, m, "t", "req-1", 40)
	if !set.Settled || set.Reason != "SETTLED" {
		t.Fatalf("expected SETTLED, got %+v", set)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 60, Frozen: 0, Used: 40})
}

func TestSettleIsIdempotent(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "req-1", 100)
	mustSettle(t, m, "t", "req-1", 40)

	again := mustSettle(t, m, "t", "req-1", 40)
	if again.Settled || again.Reason != "ALREADY_SETTLED" {
		t.Fatalf("expected ALREADY_SETTLED on second settle, got %+v", again)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 60, Frozen: 0, Used: 40})
}

func TestSettleActualExceedsReservationDeductsExtra(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "req-1", 60)
	mustSettle(t, m, "t", "req-1", 90)
	assertBalance(t, m, "t", QuotaBalance{Balance: 10, Frozen: 0, Used: 90})
}

func TestSettleActualExhaustsBalanceWithoutGoingNegative(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "req-1", 80)
	set := mustSettle(t, m, "t", "req-1", 150)
	if !set.Settled {
		t.Fatalf("expected settle to succeed, got %+v", set)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 0, Frozen: 0, Used: 100})
}

func TestSettleNegativeActualClampsToZero(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "req-1", 100)
	mustSettle(t, m, "t", "req-1", -5)
	assertBalance(t, m, "t", QuotaBalance{Balance: 100, Frozen: 0, Used: 0})
}

func TestSettleWithoutReservationIsRejected(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	set := mustSettle(t, m, "t", "req-unknown", 40)
	if set.Settled {
		t.Fatalf("settle without prior reserve must not settle, got %+v", set)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 100})
}

func TestReserveEnforcesRPMSlidingWindow(t *testing.T) {
	m, rdb, _ := newTestMeter(t)
	const tenant = "t-rpm"
	fixed := time.Date(2026, 11, 28, 10, 30, 0, 0, time.UTC)
	m.now = func() time.Time { return fixed }
	curMin := fixed.Unix() / 60

	mustEnsureTenant(t, m, tenant, 3, 0, 10_000)
	// Previous minute already saw 2 requests; at second 0 its weight is 1.0.
	if err := rdb.Set(context.Background(), fmt.Sprintf("quota:%s:rpm:%d", tenant, curMin-1), 2, 0).Err(); err != nil {
		t.Fatal(err)
	}

	if res := mustReserve(t, m, tenant, "req-1", 10); !res.Allowed {
		t.Fatalf("2*1.0 + 0 + 1 = 3 should pass rpm_limit=3, got %+v", res)
	}
	res := mustReserve(t, m, tenant, "req-2", 10)
	if res.Allowed || res.Reason != "RPM_EXCEEDED" {
		t.Fatalf("2*1.0 + 1 + 1 = 4 should exceed rpm_limit=3, got %+v", res)
	}

	// Late in the minute the previous window has mostly decayed (weight 1/60).
	fixed = fixed.Add(59 * time.Second)
	if res := mustReserve(t, m, tenant, "req-3", 10); !res.Allowed {
		t.Fatalf("2/60 + 1 + 1 should pass rpm_limit=3, got %+v", res)
	}
}

func TestReserveEnforcesTPMLimit(t *testing.T) {
	m, _, _ := newTestMeter(t)
	const tenant = "t-tpm"
	mustEnsureTenant(t, m, tenant, 0, 1000, 10_000)

	if res := mustReserve(t, m, tenant, "req-1", 600); !res.Allowed {
		t.Fatalf("first 600 tokens should pass tpm_limit=1000, got %+v", res)
	}
	res := mustReserve(t, m, tenant, "req-2", 600)
	if res.Allowed || res.Reason != "TPM_EXCEEDED" {
		t.Fatalf("600 + 600 should exceed tpm_limit=1000, got %+v", res)
	}
	// A rejected reservation must not touch the balance.
	assertBalance(t, m, tenant, QuotaBalance{Balance: 9400, Frozen: 600})
}

func TestSettleRefundRestoresTPMBucket(t *testing.T) {
	m, _, mr := newTestMeter(t)
	const tenant = "t-tpm"
	fixed := time.Date(2026, 11, 28, 10, 30, 0, 0, time.UTC)
	m.now = func() time.Time { return fixed }
	curMin := fixed.Unix() / 60
	tpmKey := fmt.Sprintf("quota:%s:tpm:%d", tenant, curMin)

	mustEnsureTenant(t, m, tenant, 0, 1000, 10_000)
	mustReserve(t, m, tenant, "req-1", 600)
	mustSettle(t, m, tenant, "req-1", 100)

	if got, _ := mr.Get(tpmKey); got != "100" {
		t.Fatalf("tpm bucket after refund = %s, want 100", got)
	}
	// With the bucket restored, another 600 fits under the limit again.
	if res := mustReserve(t, m, tenant, "req-2", 600); !res.Allowed {
		t.Fatalf("100 + 600 should pass tpm_limit=1000, got %+v", res)
	}
}

func TestResetTenantRestoresQuotaAndClearsBuckets(t *testing.T) {
	m, _, mr := newTestMeter(t)
	const tenant = "t-reset"
	fixed := time.Date(2026, 11, 28, 10, 30, 0, 0, time.UTC)
	m.now = func() time.Time { return fixed }
	curMin := fixed.Unix() / 60
	mustEnsureTenant(t, m, tenant, 10, 1000, 100)
	mustReserve(t, m, tenant, "req-1", 80)

	if err := m.ResetTenant(context.Background(), tenant, 20, 2000, 500); err != nil {
		t.Fatalf("ResetTenant: %v", err)
	}
	assertBalance(t, m, tenant, QuotaBalance{Balance: 500})
	for _, suffix := range []string{"rpm", "tpm"} {
		for _, min := range []int64{curMin, curMin - 1} {
			if mr.Exists(fmt.Sprintf("quota:%s:%s:%d", tenant, suffix, min)) {
				t.Fatalf("stale %s bucket for minute %d survived ResetTenant", suffix, min)
			}
		}
	}
	// New limits take effect immediately; TPM is checked before balance.
	if res := mustReserve(t, m, tenant, "req-2", 2001); res.Allowed || res.Reason != "TPM_EXCEEDED" {
		t.Fatalf("expected TPM_EXCEEDED under new tpm_limit=2000, got %+v", res)
	}
}

func TestEnsureTenantPreservesLiveState(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "req-1", 50)

	// A metadata reload with a different nominal balance must not clobber live counters.
	mustEnsureTenant(t, m, "t", 0, 0, 1000)
	assertBalance(t, m, "t", QuotaBalance{Balance: 50, Frozen: 50})
}

func TestConcurrentSettleSameRequestIsIdempotent(t *testing.T) {
	m, _, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t-idem", 0, 0, 500)
	if res := mustReserve(t, m, "t-idem", "req-same", 200); !res.Allowed {
		t.Fatalf("reserve failed: %+v", res)
	}

	const workers = 16
	var wg sync.WaitGroup
	var settledCount atomic.Int64
	var alreadyCount atomic.Int64

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := m.Settle(context.Background(), "t-idem", "req-same", 75)
			if err != nil {
				t.Errorf("Settle error: %v", err)
				return
			}
			if res.Settled {
				settledCount.Add(1)
			} else if res.Reason == "ALREADY_SETTLED" {
				alreadyCount.Add(1)
			} else {
				t.Errorf("unexpected settle reason: %q", res.Reason)
			}
		}()
	}
	wg.Wait()

	if settledCount.Load() != 1 || alreadyCount.Load() != workers-1 {
		t.Fatalf("settled=%d already=%d, want 1 and %d", settledCount.Load(), alreadyCount.Load(), workers-1)
	}
	assertBalance(t, m, "t-idem", QuotaBalance{Balance: 425, Frozen: 0, Used: 75})
}

func TestReservationReplayAndPendingLifetime(t *testing.T) {
	m, db, mr := newTestMeter(t)
	ctx := context.Background()
	mustEnsureTenant(t, m, "t", 2, 100, 100)
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := m.Reserve(ctx, "t", "same", 40)
			if err != nil || !r.Allowed {
				t.Errorf("reserve replay: %+v %v", r, err)
			}
		}()
	}
	wg.Wait()
	assertBalance(t, m, "t", QuotaBalance{Balance: 60, Frozen: 40})
	if r := mustReserve(t, m, "t", "same", 41); r.Allowed || r.Reason != "RESERVATION_CONFLICT" {
		t.Fatal(r)
	}
	if !mustReserve(t, m, "t", "second", 60).Allowed {
		t.Fatal("replay consumed rate limit")
	}
	mustSettle(t, m, "t", "second", 0)
	mr.FastForward(2 * time.Hour)
	if n, err := db.ZCard(ctx, "quota:t:pending").Result(); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if r := mustSettle(t, m, "t", "same", 105); !r.Settled || r.Charged != 100 {
		t.Fatal(r)
	}
	if r := mustSettle(t, m, "t", "same", 105); r.Reason != "ALREADY_SETTLED" || r.Charged != 100 {
		t.Fatal(r)
	}
	if r := mustSettle(t, m, "t", "same", 100); r.Reason != "SETTLEMENT_CONFLICT" {
		t.Fatal(r)
	}
	if r := mustReserve(t, m, "t", "same", 40); r.Allowed || r.Reason != "ALREADY_SETTLED" {
		t.Fatal(r)
	}
	assertBalance(t, m, "t", QuotaBalance{Used: 100})
	if mr.Exists("quota:t:pending") {
		t.Fatal("pending entry survived settlement")
	}
	mr.FastForward(2 * time.Hour)
	if r := mustSettle(t, m, "t", "same", 105); r.Reason != "RESERVATION_MISSING" {
		t.Fatal(r)
	}
}

func TestResetFencesOldReservations(t *testing.T) {
	m, db, _ := newTestMeter(t)
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "old", 30)
	if err := m.ResetTenant(context.Background(), "t", 0, 0, 100); err != nil {
		t.Fatal(err)
	}
	mustReserve(t, m, "t", "new", 50)
	if r := mustSettle(t, m, "t", "old", 10); r.Reason != "ACCOUNT_CHANGED" {
		t.Fatal(r)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 50, Frozen: 50})
	ctx := context.Background()
	if db.ZCard(ctx, pendingKey("t")).Val() != 1 || db.ZScore(ctx, pendingKey("t")+":archive:0", "old").Err() != nil {
		t.Fatal("old pending request was not archived")
	}
	score, err := db.ZScore(ctx, pendingKey("t"), "new").Result()
	if err != nil {
		t.Fatal(err)
	}
	if r, err := m.ReleaseUnforwarded(ctx, "t", "new", int64(score)-1); err != nil || r.Reason != "RESERVATION_CONFLICT" {
		t.Fatal(r, err)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 50, Frozen: 50})
	if r, err := m.ReleaseUnforwarded(ctx, "t", "new", int64(score)); err != nil || !r.Settled {
		t.Fatal(r, err)
	}
	if r, err := m.ReleaseUnforwarded(ctx, "t", "new", int64(score)); err != nil || r.Reason != "ALREADY_SETTLED" {
		t.Fatal(r, err)
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 100})
}
