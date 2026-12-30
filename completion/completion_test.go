package completion

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/internal/testutil"
	"github.com/improvtrace/stateflux/queue"
)

func TestEventRoundTrip(t *testing.T) {
	e := Event{
		TaskID:      42,
		UUID:        "task_42",
		Resource:    "example",
		ExecVersion: 3,
		Outcome:     "succeeded",
		Error:       "",
		Node:        "node-2",
		FinishedAt:  time.UnixMilli(1700000000000),
	}
	got, err := Decode(Encode(e))
	require.NoError(t, err)
	assert.Equal(t, e, got)
}

func TestDecodeRejectsMissingFields(t *testing.T) {
	base := Encode(Event{TaskID: 1, Outcome: "succeeded", FinishedAt: time.UnixMilli(1)})
	_, err := Decode(base)
	require.NoError(t, err)

	for _, field := range []string{fieldOutcome, fieldTaskID, fieldFinishedAt} {
		broken := base
		delete(broken, field)
		_, err := Decode(broken)
		assert.Error(t, err, "缺 %s 的事件必须报错", field)
	}
	_, err = Decode(map[string]any{fieldTaskID: "x", fieldOutcome: "succeeded", fieldExecVersion: "0", fieldFinishedAt: "1"})
	assert.Error(t, err, "task_id 非数字必须报错")
}

func TestProducerOnCompletionEmits(t *testing.T) {
	_, rdb := testutil.MiniredisServer(t)
	p := NewProducer(rdb, "node-2")
	ctx := context.Background()

	// 进程内 int64 taskID：正常发事件
	p.OnCompletion(ctx, &queue.Signature{
		UUID: "task_7", Name: "echo",
		Args:    []queue.Arg{{Type: "string", Value: "{}"}, {Type: "int64", Value: int64(7)}},
		Headers: queue.Headers{"AttributeResource": "echo"},
	}, queue.Completion{Outcome: queue.CompletionSucceeded, FinishedAt: time.UnixMilli(1000)})
	// worker 侧 JSON 往返的 json.Number taskID：同样发事件
	p.OnCompletion(ctx, &queue.Signature{
		UUID: "task_8", Name: "echo",
		Args:    []queue.Arg{{Type: "string", Value: "{}"}, {Type: "json.Number", Value: json.Number("8")}},
		Headers: queue.Headers{},
	}, queue.Completion{Outcome: queue.CompletionFailed, Error: "boom", FinishedAt: time.UnixMilli(2000)})
	// taskID=0（无状态直发）：不发事件
	p.OnCompletion(ctx, &queue.Signature{
		UUID: "stateless_x", Name: "sayhello",
		Args: []queue.Arg{{Type: "string", Value: "{}"}, {Type: "int64", Value: int64(0)}},
	}, queue.Completion{Outcome: queue.CompletionSucceeded, FinishedAt: time.UnixMilli(3000)})

	evts := readAll(t, ctx, rdb)
	require.Len(t, evts, 2, "无状态直发不发事件")

	first := evts[0]
	assert.Equal(t, int64(7), first.TaskID)
	assert.Equal(t, "task_7", first.UUID)
	assert.Equal(t, "echo", first.Resource, "resource 取 AttributeResource header")
	assert.Equal(t, "node-2", first.Node)
	assert.Equal(t, "succeeded", first.Outcome)
	assert.Equal(t, int64(1000), first.FinishedAt.UnixMilli())

	second := evts[1]
	assert.Equal(t, int64(8), second.TaskID, "json.Number 的 taskID 照常解析")
	assert.Equal(t, "echo", second.Resource, "resource 缺省取 Name")
	assert.Equal(t, "failed", second.Outcome)
	assert.Equal(t, "boom", second.Error)
}

func TestConsumerHandlesAndAcks(t *testing.T) {
	_, rdb := testutil.MiniredisServer(t)
	ctx := context.Background()
	require.NoError(t, emit(ctx, rdb, Event{TaskID: 11, UUID: "task_11", Resource: "echo", Outcome: "succeeded", FinishedAt: time.UnixMilli(1)}))
	require.NoError(t, emit(ctx, rdb, Event{TaskID: 12, UUID: "task_12", Resource: "echo", Outcome: "failed", Error: "x", FinishedAt: time.UnixMilli(2)}))

	rec := &eventRecorder{}
	c := NewConsumer(rdb, "node-1", rec.handle)
	c.block = 100 * time.Millisecond // 缩短取消时阻塞读的退出等待
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- c.Run(runCtx) }()

	waitFor(t, "两条事件都被处理", func() bool { return rec.count() == 2 })
	assert.Equal(t, 0, pendingCount(t, ctx, rdb), "处理成功的事件全部确认")
	cancel()
	assert.ErrorIs(t, <-done, context.Canceled, "随 ctx 取消退出")

	got := rec.snapshot()
	assert.Equal(t, int64(11), got[0].TaskID)
	assert.Equal(t, "failed", got[1].Outcome)
}

func TestConsumerReprocessesUnacked(t *testing.T) {
	_, rdb := testutil.MiniredisServer(t)
	ctx := context.Background()
	require.NoError(t, emit(ctx, rdb, Event{TaskID: 21, UUID: "task_21", Resource: "echo", Outcome: "succeeded", FinishedAt: time.UnixMilli(1)}))

	// 第一轮 handler 失败：事件留在 pending 不确认（rec 只记成功，count=0）
	fail := true
	rec := &eventRecorder{}
	rec.fail = &fail
	c := NewConsumer(rdb, "node-1", rec.handle)
	c.ensureGroup(ctx)
	c.readBatch(ctx)
	assert.Equal(t, 0, rec.count(), "handler 失败不记成功")
	assert.Equal(t, 1, pendingCount(t, ctx, rdb), "处理失败不确认")

	// 第二轮 handler 成功：pending 里的条目重投并被确认（消费循环每轮先
	// 消化自己的 pending，processPending 即该路径）
	fail = false
	c.processPending(ctx)
	require.Equal(t, 1, rec.count(), "pending 条目被再次投递")
	assert.Equal(t, 0, pendingCount(t, ctx, rdb))
}

func TestConsumerTakeoverStalePending(t *testing.T) {
	s, rdb := testutil.MiniredisServer(t)
	ctx := context.Background()
	require.NoError(t, emit(ctx, rdb, Event{TaskID: 31, UUID: "task_31", Resource: "echo", Outcome: "succeeded", FinishedAt: time.UnixMilli(1)}))

	// node-1 读走事件但 handler 失败：条目停在 node-1 的 pending
	fail := true
	rec := &eventRecorder{}
	rec.fail = &fail
	node1 := NewConsumer(rdb, "node-1", rec.handle)
	node1.ensureGroup(ctx)
	node1.readBatch(ctx)
	require.Equal(t, 1, pendingCount(t, ctx, rdb))

	// 时钟推进越过接管阈值，node-2（控制面接管方）XAUTOCLAIM 接到并处理。
	// miniredis 的 FastForward 只推进 TTL，pending 的 idle 判定走 SetTime。
	s.SetTime(time.Now().Add(2 * time.Minute))
	node2 := NewConsumer(rdb, "node-2", rec.handle)
	node2.block = 100 * time.Millisecond // 缩短取消时阻塞读的退出等待
	rec.fail = nil
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- node2.Run(runCtx) }()
	waitFor(t, "node-2 接管失联成员的 pending", func() bool { return rec.count() >= 1 })
	cancel()
	assert.ErrorIs(t, <-done, context.Canceled, "随 ctx 取消退出")
	assert.Equal(t, 0, pendingCount(t, ctx, rdb))
}

// emit 直接 XADD 一条事件（测试装配用，绕过 Producer）。
func emit(ctx context.Context, rdb redis.UniversalClient, e Event) error {
	return rdb.XAdd(ctx, &redis.XAddArgs{Stream: Stream, Values: Encode(e)}).Err()
}

// readAll 以独立消费者读走 Stream 全部条目并解码（断言用）。显式给一个短
// BLOCK：miniredis 对未带 BLOCK 参数的 XREADGROUP 按阻塞语义等待新条目。
func readAll(t *testing.T, ctx context.Context, rdb redis.UniversalClient) []Event {
	t.Helper()
	require.NoError(t, rdb.XGroupCreateMkStream(ctx, Stream, "inspect", "0").Err())
	var out []Event
	for {
		streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: "inspect", Consumer: "reader", Streams: []string{Stream, ">"},
			Count: 64, Block: 50 * time.Millisecond,
		}).Result()
		if errors.Is(err, redis.Nil) {
			break
		}
		require.NoError(t, err)
		for _, s := range streams {
			for _, msg := range s.Messages {
				e, err := Decode(msg.Values)
				require.NoError(t, err)
				out = append(out, e)
			}
		}
	}
	return out
}

// pendingCount 返回消费组 control 的 pending 条目数。
func pendingCount(t *testing.T, ctx context.Context, rdb redis.UniversalClient) int {
	t.Helper()
	pending, err := rdb.XPending(ctx, Stream, Group).Result()
	require.NoError(t, err)
	return int(pending.Count)
}

// eventRecorder 记录 handler 收到的事件；fail 非 nil 时 handler 失败。
type eventRecorder struct {
	mu     sync.Mutex
	fail   *bool
	events []Event
}

func (r *eventRecorder) handle(_ context.Context, e Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil && *r.fail {
		return errors.New("db down")
	}
	r.events = append(r.events, e)
	return nil
}

func (r *eventRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.events)
}

func (r *eventRecorder) snapshot() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.events...)
}

// waitFor 以 20ms 步进轮询 cond 直到成立，超时 Fatal。
func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("等待超时: %s", desc)
}
