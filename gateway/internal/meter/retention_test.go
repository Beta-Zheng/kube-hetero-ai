package meter

import (
	"context"
	"testing"
	"time"
)

func TestRetentionOnlyExpiresReviewedRecords(t *testing.T) {
	ctx := context.Background()
	m, db, mr := newTestMeter(t)
	l := Ledger{meter: m}
	for i := 0; i < 2; i++ {
		if err := l.Enqueue(UsageRecord{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.flushPending(ctx, nil); err != nil {
		t.Fatal(err)
	}
	rows, err := db.XRange(ctx, deadStream, "-", "+").Result()
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	id := rows[0].ID
	if err := m.ResolveDead(ctx, id, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := m.ResolveDead(ctx, id, time.Hour); err == nil {
		t.Fatal("duplicate resolution")
	}
	key := deadStream + ":resolved:" + id
	if !mr.Exists(key) {
		t.Fatal("lost retained event")
	}
	mustEnsureTenant(t, m, "t", 0, 0, 100)
	mustReserve(t, m, "t", "old", 30)
	mustReserve(t, m, "t", "other", 20)
	if err := m.ResetTenant(ctx, "t", 0, 0, 100); err != nil {
		t.Fatal(err)
	}
	mustReserve(t, m, "t", "live", 20)
	if err := m.ResolveArchive(ctx, "t", "live", 0, time.Hour); err == nil {
		t.Fatal("accepted active reservation")
	}
	if err := m.ResolveArchive(ctx, "t", "old", 0, time.Hour); err != nil {
		t.Fatal(err)
	}
	if !mr.Exists(reqKey("t", "old")) {
		t.Fatal("lost retained request")
	}
	mr.FastForward(2 * time.Hour)
	if mr.Exists(key) || mr.Exists(reqKey("t", "old")) || !mr.Exists(reqKey("t", "other")) || db.XLen(ctx, deadStream).Val() != 1 || db.ZCard(ctx, pendingKey("t")+":archive:0").Val() != 1 {
		t.Fatal("incorrect retention")
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 80, Frozen: 20})
}
