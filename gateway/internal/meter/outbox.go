package meter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5/pgconn"
	"log"
	"math"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

var (
	errUsageInsert = errors.New("insert usage record")
	quarantined    = prometheus.NewCounter(prometheus.CounterOpts{Name: "hetero_gateway_ledger_quarantined_total", Help: "Invalid usage events moved to the dead letter stream."})
	ledgerFailures = prometheus.NewCounter(prometheus.CounterOpts{Name: "hetero_gateway_ledger_flush_failures_total", Help: "Failed ledger read, commit or acknowledgement attempts."})
	ledgerPending  = prometheus.NewGauge(prometheus.GaugeOpts{Name: "hetero_gateway_ledger_pending", Help: "Last observed number of unacknowledged events in the shared Redis stream."})
)

func init() { prometheus.MustRegister(quarantined, ledgerFailures, ledgerPending) }

const (
	deadStream  = "ledger:usage:dead:v1"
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
		r, err := decodeEvent(event)
		if err != nil {
			if err := l.quarantine(ctx, event.ID, err.Error()); err != nil {
				return 0, err
			}
			continue
		}
		batch = append(batch, r)
		ids = append(ids, event.ID)
	}
	if err := l.commitEvents(ctx, write, batch, ids); err != nil {
		return 0, err
	}
	return len(events), nil
}

func decodeEvent(event redis.XMessage) (UsageRecord, error) {
	var r UsageRecord
	raw, _ := event.Values["usage"].(string)
	if err := json.Unmarshal([]byte(raw), &r); err != nil {
		return r, errors.New("invalid usage JSON")
	}
	if r.RequestID == "" || r.TenantID == "" {
		return r, errors.New("missing identity")
	}
	// pgx 在客户端编码 INTEGER 时就可能拒绝越界值，此时没有 SQLSTATE。
	for _, n := range []*int{&r.PromptTokens, &r.CompletionTokens, &r.TotalTokens, r.UpstreamPromptTokens, r.UpstreamCompletionTokens, &r.StatusCode} {
		if n != nil && (*n < 0 || *n > math.MaxInt32) {
			return r, errors.New("usage value outside integer range")
		}
	}
	if v, ok := event.Values["charged"]; ok {
		n, err := strconv.ParseInt(fmt.Sprint(v), 10, 64)
		if err != nil || n < 0 {
			return r, errors.New("invalid charge")
		}
		r.ChargedTokens = &n
		r.SettlementState = "SETTLED"
	}
	return r, nil
}

// 多个副本可能读到同一条记录。先确认原记录仍在，写入成功后才能删除。
var moveInvalid = redis.NewScript(`
local rows = redis.call("XRANGE", KEYS[1], ARGV[1], ARGV[1])
if #rows == 0 then return 0 end
redis.call("XADD", KEYS[2], "*", "source_id", ARGV[1], "reason", ARGV[2], unpack(rows[1][2]))
return redis.call("XDEL", KEYS[1], ARGV[1])
`)

func (l *Ledger) quarantine(ctx context.Context, id, reason string) error {
	n, err := moveInvalid.Run(ctx, l.meter.rdb, []string{usageStream, deadStream}, id, reason).Int()
	if err != nil {
		return fmt.Errorf("quarantine %s: %w", id, err)
	}
	if n == 1 {
		quarantined.Inc()
		log.Printf("quarantined usage event %s: %s", id, reason)
	}
	return nil
}

// 仅拆分存在数据错误的批次。连接、表结构和事务错误保留原批次重试。
func (l *Ledger) commitEvents(ctx context.Context, write batchWriter, batch []UsageRecord, ids []string) error {
	if len(batch) == 0 {
		return nil
	}
	if err := write(ctx, batch); err != nil {
		var pg *pgconn.PgError
		if !errors.Is(err, errUsageInsert) || !errors.As(err, &pg) || (pg.Code != "22003" && pg.Code != "22001" && pg.Code != "22P02" && !(pg.Code == "23514" && pg.TableName == "usage_records")) {
			return err
		}
		if len(batch) == 1 {
			return l.quarantine(ctx, ids[0], "SQLSTATE "+pg.Code)
		}
		mid := len(batch) / 2
		if err := l.commitEvents(ctx, write, batch[:mid], ids[:mid]); err != nil {
			return err
		}
		return l.commitEvents(ctx, write, batch[mid:], ids[mid:])
	}
	if err := l.meter.rdb.XDel(ctx, usageStream, ids...).Err(); err != nil {
		return fmt.Errorf("acknowledge committed events: %w", err)
	}
	return nil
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
