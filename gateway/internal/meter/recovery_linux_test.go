package meter

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// 只终止测试自己启动的 Redis。AOF 与 Unix 套接字都放在测试临时目录中。
func TestRedisAOFProcessRecovery(t *testing.T) {
	binary := os.Getenv("TEST_REDIS_SERVER")
	if binary == "" {
		t.Skip("set TEST_REDIS_SERVER to a local Redis 7.4 binary")
	}
	dir := t.TempDir()
	sock := filepath.Join(dir, "r.sock")
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	db := redis.NewClient(&redis.Options{Network: "unix", Addr: sock, MaxRetries: -1, DialTimeout: time.Second})
	defer db.Close()
	m := NewRedisMeter(db)
	start := func() func() {
		// 使用 appendfsync always，确保 SIGKILL 紧跟 Reserve/Settle 之后时 AOF 已落盘，避免 everysec 窗口导致测试偶发丢失最后一条命令。
		cmd := exec.CommandContext(ctx, binary, "--port", "0", "--unixsocket", sock, "--dir", dir, "--appendonly", "yes", "--appendfsync", "always", "--save", "", "--maxmemory-policy", "noeviction")
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		stop := func() {
			if cmd.ProcessState != nil {
				return
			}
			if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Error(err)
			}
			var exit *exec.ExitError
			if err := cmd.Wait(); !errors.As(err, &exit) {
				t.Errorf("expected interrupted test Redis, got %v", err)
			}
		}
		t.Cleanup(stop)
		for i := 0; i < 100; i++ {
			if db.Ping(ctx).Err() == nil {
				return stop
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatal("Redis did not start")
		return nil
	}
	stop := start()
	mustEnsureTenant(t, m, "t", 0, 0, 1000)
	if r := mustReserve(t, m, "t", "inflight", 200); !r.Allowed {
		t.Fatal(r)
	}
	stop()
	if r, err := m.Reserve(ctx, "t", "offline", 1); err == nil || r.Allowed {
		t.Fatalf("reservation during downtime: %+v %v", r, err)
	}
	if _, err := m.Settle(ctx, "t", "inflight", 75); err == nil {
		t.Fatal("settlement succeeded during downtime")
	}
	stop = start()
	assertBalance(t, m, "t", QuotaBalance{Balance: 800, Frozen: 200})
	if n, err := db.ZCard(ctx, pendingKey("t")).Result(); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	rec := UsageRecord{TenantID: "t", RequestID: "inflight", TotalTokens: 75}
	for _, first := range []bool{true, false} {
		result, err := m.SettleWithUsage(ctx, "t", "inflight", 75, &rec)
		if err != nil || !result.Recorded || result.Settled != first || result.Charged != 75 {
			t.Fatal(result, err)
		}
		if first {
			stop()
			stop = start()
		}
	}
	assertBalance(t, m, "t", QuotaBalance{Balance: 925, Used: 75})
	if n, err := db.ZCard(ctx, pendingKey("t")).Result(); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if n, err := db.XLen(ctx, usageStream).Result(); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	stop()
}
