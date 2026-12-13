package meter

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

var (
	ledgerFailures = prometheus.NewCounter(prometheus.CounterOpts{Name: "hetero_gateway_ledger_flush_failures_total", Help: "Failed ledger read, commit or acknowledgement attempts."})
	ledgerPending  = prometheus.NewGauge(prometheus.GaugeOpts{Name: "hetero_gateway_ledger_pending", Help: "Last observed number of unacknowledged events in the shared Redis stream."})
)

func init() { prometheus.MustRegister(ledgerFailures, ledgerPending) }

const (
	usageStream = "ledger:usage:v1"
	maxBacklog  = 4096
	batchSize   = 64
)

// Enqueue 保存未确认的结算结果。即使结算响应丢失导致重复事件，已确认的账单也不会被覆盖。
func (l *Ledger) Enqueue(rec UsageRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return l.meter.rdb.XAdd(ctx, &redis.XAddArgs{Stream: usageStream, Values: map[string]any{"usage": string(data)}}).Err()
}

type batchWriter func(context.Context, []UsageRecord) error

// 仅删除已提交批次的确切 ID。并发消费者或确认丢失可能重放，由 PG 请求 ID 去重。
func (l *Ledger) flushPending(ctx context.Context, write batchWriter) (int, error) {
	pipe := l.meter.rdb.Pipeline()
	size := pipe.XLen(ctx, usageStream)
	read := pipe.XRangeN(ctx, usageStream, "-", "+", batchSize)
	if _, err := pipe.Exec(ctx); err != nil {
		return 0, err
	}
	ledgerPending.Set(float64(size.Val()))
	events, err := read.Result()
	if err != nil || len(events) == 0 {
		return 0, err
	}
	ids := make([]string, 0, len(events))
	batch := make([]UsageRecord, 0, len(events))
	for _, event := range events {
		var r UsageRecord
		raw, _ := event.Values["usage"].(string)
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return 0, fmt.Errorf("event %s: %w", event.ID, err)
		}
		if r.RequestID == "" || r.TenantID == "" {
			return 0, fmt.Errorf("missing identity on event %s", event.ID)
		}
		if v, ok := event.Values["charged"]; ok {
			n, err := strconv.ParseInt(fmt.Sprint(v), 10, 64)
			if err != nil || n < 0 {
				return 0, fmt.Errorf("invalid charge on event %s", event.ID)
			}
			r.ChargedTokens = &n
			r.SettlementState = "SETTLED"
		}
		batch = append(batch, r)
		ids = append(ids, event.ID)
	}
	if err := write(ctx, batch); err != nil {
		return 0, err
	}
	if err := l.meter.rdb.XDel(ctx, usageStream, ids...).Err(); err != nil {
		return 0, fmt.Errorf("acknowledge committed events: %w", err)
	}
	return len(batch), nil
}

func (l *Ledger) RunFlushLoop(ctx context.Context) {
	delay := time.Duration(0)
	backoff := 200 * time.Millisecond
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		n, err := l.flushPending(attempt, l.flushBatch)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			ledgerFailures.Inc()
			log.Printf("ledger flush failed, retaining events: %v", err)
			delay = backoff
			backoff = min(2*backoff, 5*time.Second)
			continue
		}
		backoff = 200 * time.Millisecond
		delay = backoff
		if n == batchSize {
			delay = 0
		}
	}
}

// Drain 在 HTTP 请求和消费协程退出之后调用，超时未确认的事件留给下次启动。
func (l *Ledger) Drain(ctx context.Context) error {
	for {
		n, err := l.flushPending(ctx, l.flushBatch)
		if err != nil || n < batchSize {
			return err
		}
	}
}
