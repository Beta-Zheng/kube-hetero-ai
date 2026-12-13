package meter

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
	"testing"
)

func TestQuarantinePreservesOtherTenants(t *testing.T) {
	ctx := context.Background()
	m, db, _ := newTestMeter(t)
	l := &Ledger{meter: m}
	id, err := db.XAdd(ctx, &redis.XAddArgs{Stream: usageStream, Values: map[string]any{"usage": "{}"}}).Result()
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Enqueue(UsageRecord{TenantID: "bad", RequestID: "bad", TotalTokens: -1}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"good", "overflow", "other"} {
		if err := l.Enqueue(UsageRecord{TenantID: name, RequestID: name}); err != nil {
			t.Fatal(err)
		}
	}
	var committed string
	n, err := l.flushPending(ctx, func(_ context.Context, b []UsageRecord) error {
		for _, r := range b {
			if r.RequestID == "overflow" {
				return errors.Join(errUsageInsert, &pgconn.PgError{Code: "22003"})
			}
		}
		for _, r := range b {
			committed += r.RequestID
		}
		return nil
	})
	if err != nil || n != 5 || committed != "goodother" || db.XLen(ctx, usageStream).Val() != 0 {
		t.Fatal(n, err, committed)
	}
	if err := l.quarantine(ctx, id, "duplicate"); err != nil {
		t.Fatal(err)
	}
	dead, err := db.XRange(ctx, deadStream, "-", "+").Result()
	if err != nil || len(dead) != 3 || dead[0].Values["source_id"] != id || dead[0].Values["usage"] != "{}" || dead[2].Values["reason"] != "SQLSTATE 22003" {
		t.Fatal(dead, err)
	}
}
func TestQuarantineFailureRetainsEvent(t *testing.T) {
	ctx := context.Background()
	m, db, _ := newTestMeter(t)
	l := &Ledger{meter: m}
	if err := db.Set(ctx, deadStream, "wrong type", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := l.Enqueue(UsageRecord{}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.flushPending(ctx, nil); err == nil || db.XLen(ctx, usageStream).Val() != 1 {
		t.Fatal(err)
	}
}
