package queue

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/internal/testutil"
)

// newTestBroker 构造 miniredis 上的 broker（默认队列 test-queue，轮询间隔取
// 短值），返回 broker 与 Redis 客户端供预置数据。
func newTestBroker(t *testing.T) (*RedisBroker, redis.UniversalClient) {
	t.Helper()
	rdb := testutil.Miniredis(t)
	cnf := &Config{
		DefaultQueue: "test-queue",
		Redis: &RedisConfig{
			NormalTasksPollPeriod:  20,
			DelayedTasksPollPeriod: 20,
		},
	}
	return NewRedisBrokerWithClient(cnf, rdb).(*RedisBroker), rdb
}

// taskMsg 把 Signature 编码为队列消息（消费侧的输入形态）。
func taskMsg(t *testing.T, sig *Signature) []byte {
	t.Helper()
	data, err := json.Marshal(sig)
	require.NoError(t, err)
	return data
}

func TestBrokerPublishAndPending(t *testing.T) {
	ctx := context.Background()
	b, _ := newTestBroker(t)

	sig := &Signature{UUID: "task_1", Name: "echo"}
	require.NoError(t, b.Publish(ctx, sig))
	assert.Equal(t, "test-queue", sig.RoutingKey, "无路由时回落 DefaultQueue")

	// 消息在队列里，可反序列化还原
	pending, err := b.GetPendingTasks(ctx, "test-queue")
	require.NoError(t, err)
	require.Len(t, pending, 1)
	assert.Equal(t, "task_1", pending[0].UUID)

	// 显式 RoutingKey 保持不变
	sig2 := &Signature{UUID: "task_2", Name: "echo", RoutingKey: "custom"}
	require.NoError(t, b.Publish(ctx, sig2))
	assert.Equal(t, "custom", sig2.RoutingKey)
}

func TestBrokerPublishETADelayed(t *testing.T) {
	ctx := context.Background()
	b, _ := newTestBroker(t)

	eta := time.Now().UTC().Add(time.Hour)
	sig := &Signature{UUID: "task_eta", Name: "echo", ETA: &eta}
	require.NoError(t, b.Publish(ctx, sig))

	// 未来 ETA 进延迟集合而非队列
	pending, err := b.GetPendingTasks(ctx, "test-queue")
	require.NoError(t, err)
	assert.Empty(t, pending)
	delayed, err := b.GetDelayedTasks(ctx)
	require.NoError(t, err)
	require.Len(t, delayed, 1)
	assert.Equal(t, "task_eta", delayed[0].UUID)
}

func TestBrokerNextDelayedTask(t *testing.T) {
	ctx := context.Background()
	b, rdb := newTestBroker(t)

	// 已到期的延迟任务被弹出（WATCH/MULTI/EXEC 原子 ZREM）
	msg := taskMsg(t, &Signature{UUID: "task_d1", Name: "echo"})
	require.NoError(t, rdb.ZAdd(ctx, b.redisDelayedTasksKey, redis.Z{
		Score:  float64(time.Now().Add(-time.Second).UnixNano()),
		Member: msg,
	}).Err())

	got, err := b.nextDelayedTask(b.redisDelayedTasksKey)
	require.NoError(t, err)
	var sig Signature
	require.NoError(t, json.Unmarshal(got, &sig))
	assert.Equal(t, "task_d1", sig.UUID)

	// 弹出后集合为空（同一消息不会被二次消费）
	n, err := rdb.ZCard(ctx, b.redisDelayedTasksKey).Result()
	require.NoError(t, err)
	assert.Zero(t, n)
}

func TestBrokerStopConsumingUnblocks(t *testing.T) {
	b, _ := newTestBroker(t)

	// BLPOP 阻塞中调用 StopConsuming：靠 ctx 取消即时返回，而不是等满轮询周期
	done := make(chan struct{})
	go func() {
		_, _ = b.StartConsuming("tag", 1, nopProcessor{queue: "test-queue"})
		close(done)
	}()
	time.Sleep(80 * time.Millisecond) // 等消费循环进入 BLPOP
	start := time.Now()
	b.StopConsuming()
	select {
	case <-done:
		assert.Less(t, time.Since(start), 3*time.Second, "停机应即时返回")
	case <-time.After(10 * time.Second):
		t.Fatal("StopConsuming 未解除消费循环阻塞")
	}
}

func TestBrokerConsumeOneRequeueUnregistered(t *testing.T) {
	ctx := context.Background()
	b, _ := newTestBroker(t)

	b.SetTaskRegisteredFunc(func(name string) bool { return name == "known" })

	// 未注册且未声明忽略：消息重投回队列（至少一次语义，不静默丢弃）
	msg := taskMsg(t, &Signature{UUID: "task_g", Name: "ghost"})
	require.NoError(t, b.consumeOne(msg, nopProcessor{queue: "test-queue"}))
	pending, err := b.GetPendingTasks(ctx, "test-queue")
	require.NoError(t, err)
	require.Len(t, pending, 1)
	assert.Equal(t, "task_g", pending[0].UUID)

	// 未注册但声明忽略：直接丢弃，不重投
	drop := taskMsg(t, &Signature{UUID: "task_x", Name: "ghost", IgnoreWhenTaskNotRegistered: true})
	require.NoError(t, b.consumeOne(drop, nopProcessor{queue: "test-queue"}))
	pending, err = b.GetPendingTasks(ctx, "test-queue")
	require.NoError(t, err)
	require.Len(t, pending, 1, "忽略标记的消息不入队")

	// 非法 JSON：返回可分类的解码错误
	err = b.consumeOne([]byte("{not-json"), nopProcessor{queue: "test-queue"})
	var decode ErrCouldNotUnmarshalTaskSignature
	assert.ErrorAs(t, err, &decode)
}

// nopProcessor 是消费侧测试桩：只声明自定义队列名。
type nopProcessor struct{ queue string }

func (p nopProcessor) Process(*Signature) error { return nil }
func (p nopProcessor) CustomQueue() string      { return p.queue }
