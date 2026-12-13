package meter

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis Stream 不能按单条事件设置 TTL。只移走已核对的事件，避免按时间裁剪整个流。
var resolveDead = redis.NewScript(`
local rows = redis.call("XRANGE", KEYS[1], ARGV[1], ARGV[1])
if #rows == 0 or redis.call("EXISTS", KEYS[2]) == 1 then return 0 end
redis.call("XADD", KEYS[2], ARGV[1], unpack(rows[1][2]))
redis.call("PEXPIRE", KEYS[2], ARGV[2])
return redis.call("XDEL", KEYS[1], ARGV[1])
`)

var resolveArchive = redis.NewScript(`
if not redis.call("ZSCORE", KEYS[1], ARGV[1]) or
   redis.call("ZSCORE", KEYS[2], ARGV[1]) or
   redis.call("HGET", KEYS[3], "state") ~= "reserved" or
   (redis.call("HGET", KEYS[3], "epoch") or "0") ~= ARGV[2] or
   tonumber(redis.call("HGET", KEYS[4], "epoch") or "0") <= tonumber(ARGV[2])
then return 0 end
redis.call("HSET", KEYS[3], "state", "archived")
redis.call("PEXPIRE", KEYS[3], ARGV[3])
return redis.call("ZREM", KEYS[1], ARGV[1])
`)

var eventID = regexp.MustCompile(`^[0-9]+-[0-9]+$`)

func (m *RedisMeter) ResolveDead(ctx context.Context, id string, retain time.Duration) error {
	if !eventID.MatchString(id) || retain < time.Second {
		return errors.New("expected a stream ID and retention of at least one second")
	}
	n, err := resolveDead.Run(ctx, m.rdb, []string{deadStream, deadStream + ":resolved:" + id}, id, retain.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("dead letter missing or already resolved")
	}
	return nil
}

func (m *RedisMeter) ResolveArchive(ctx context.Context, tenant, id string, epoch int64, retain time.Duration) error {
	if tenant == "" || id == "" || epoch < 0 || retain < time.Second {
		return errors.New("invalid reservation or retention")
	}
	version := strconv.FormatInt(epoch, 10)
	keys := []string{pendingKey(tenant) + ":archive:" + version, pendingKey(tenant), reqKey(tenant, id), acctKey(tenant)}
	n, err := resolveArchive.Run(ctx, m.rdb, keys, id, version, retain.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("reservation missing, active or from another epoch")
	}
	return nil
}
