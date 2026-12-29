package schedule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/internal/testutil"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
)

// TestAttributeHeaders 断言表行的目标节点属性注入 Signature headers；值为
// 空（不限）的属性不写 header，交由 dispatch 走下一级规则。
func TestAttributeHeaders(t *testing.T) {
	headers, err := attributeHeaders(&states.TaskPersistent{
		Id: 7, Resource: "echo",
		ClaimedNode: "node-2", Node: "node-3", Label: "disk=ssd;zone=a;zone=b",
		HashBucket: 42, Vpc: "v1",
	})
	assert.NoError(t, err)
	assert.Equal(t, queue.Headers{
		dispatch.AttributeResource:    "echo",
		dispatch.AttributeVpcs:        "v1",
		dispatch.AttributeLabels:      map[string][]string{"disk": {"ssd"}, "zone": {"a", "b"}},
		dispatch.AttributeClaimedNode: "node-2",
		dispatch.AttributeTargetNode:  "node-3",
		dispatch.AttributeHashBucket:  "42",
	}, headers)

	headers, err = attributeHeaders(&states.TaskPersistent{Id: 7, Resource: "echo", Label: " ; "})
	assert.NoError(t, err)
	assert.Equal(t, queue.Headers{dispatch.AttributeResource: "echo"}, headers)

	// label 非法即报错：约束不能被静默放弃
	_, err = attributeHeaders(&states.TaskPersistent{Id: 7, Resource: "echo", Label: "ssd"})
	assert.ErrorContains(t, err, `"ssd"`)
}

// TestSignature 断言从表行组装的 Signature：RoutingKey 留空交 dispatch 路由，
// headers 与 attributeHeaders 一致；label 非法时不组装，任务不发布。
func TestSignature(t *testing.T) {
	reg, err := tasks.NewRegistry(&tasks.TaskSpec{
		Resource: "echo",
		Handler:  func(string, int64) error { return nil },
		Retries:  3,
	})
	assert.NoError(t, err)
	p := NewPublisher(nil, nil, reg, nil, "node-1")

	sig, err := p.signature(&states.TaskPersistent{
		Id: 7, Resource: "echo", Payload: []byte(`{"a":1}`),
		ClaimedNode: "node-1", HashBucket: 9,
	})
	assert.NoError(t, err)
	assert.Equal(t, "task_7", sig.UUID)
	assert.Equal(t, "echo", sig.Name)
	assert.Equal(t, 3, sig.RetryCount)
	assert.Empty(t, sig.RoutingKey)
	assert.Equal(t, queue.Headers{
		dispatch.AttributeResource:    "echo",
		dispatch.AttributeClaimedNode: "node-1",
		dispatch.AttributeHashBucket:  "9",
	}, sig.Headers)

	_, err = p.signature(&states.TaskPersistent{Id: 8, Resource: "echo", Label: "zone"})
	assert.Error(t, err)
}

// claimCapture 捕获 ClaimPending 的认领条件；其余 repo 方法本测试不触达，
// 借接口嵌入保持 nil。
type claimCapture struct {
	states.TaskPersistentRepo
	got *states.TaskPersistentClaim
}

func (c *claimCapture) ClaimPending(_ context.Context, cond *states.TaskPersistentClaim) ([]*states.TaskPersistent, error) {
	c.got = cond
	return []*states.TaskPersistent{}, nil
}

// TestDispatchPendingSkipsDisabled 断言恢复通道只认领启用的资源：resources
// 为空时收敛为启用资源集合（禁用任务的行冻结在 pending）；显式指定资源时
// 原样传递；全部禁用时不触达 repo。
func TestDispatchPendingSkipsDisabled(t *testing.T) {
	reg, err := tasks.NewRegistry(
		&tasks.TaskSpec{Resource: "on", Enabled: true, Handler: okHandler},
		&tasks.TaskSpec{Resource: "off", Handler: okHandler},
	)
	assert.NoError(t, err)
	capture := &claimCapture{}
	p := NewPublisher(capture, nil, reg, nil, "node-1")

	p.DispatchPending(context.Background(), nil)
	require.NotNil(t, capture.got)
	assert.Equal(t, []string{"on"}, capture.got.Resources)

	p.DispatchPending(context.Background(), []string{"off"})
	assert.Equal(t, []string{"off"}, capture.got.Resources, "显式指定的资源原样传递")

	allOff, err := tasks.NewRegistry(&tasks.TaskSpec{Resource: "off2", Handler: okHandler})
	assert.NoError(t, err)
	capture2 := &claimCapture{}
	NewPublisher(capture2, nil, allOff, nil, "node-1").DispatchPending(context.Background(), nil)
	assert.Nil(t, capture2.got, "全部禁用时直接返回，不触达 repo")
}

// TestStatelessSignature 断言非 Durable 定时任务的直发 Signature：无表行
// （taskID=0、UUID 带 stateless_ 前缀），handler 名、固定参数与重试数取自
// 任务定义，RoutingKey 留空交 dispatch 路由。
func TestStatelessSignature(t *testing.T) {
	ts := &tasks.TaskSpec{
		Resource: "echo", SignatureName: "echo_handler", Retries: 2,
		Payload: json.RawMessage(`{"n":7}`),
	}
	sig := (&CronScheduler{}).statelessSignature(ts)
	assert.Equal(t, "echo_handler", sig.Name)
	assert.True(t, strings.HasPrefix(sig.UUID, "stateless_echo_"), sig.UUID)
	assert.Equal(t, []queue.Arg{
		{Type: "string", Value: `{"n":7}`},
		{Type: "int64", Value: int64(0)},
	}, sig.Args)
	assert.Equal(t, queue.Headers{dispatch.AttributeResource: "echo"}, sig.Headers)
	assert.Equal(t, 2, sig.RetryCount)
	assert.Empty(t, sig.RoutingKey)
}

// TestNewCronScheduler 断言定时条目的登记：非法表达式注册失败并指出资源；
// 禁用任务不注册（其非法表达式不会被触达）；启用任务逐条写日志。
func TestNewCronScheduler(t *testing.T) {
	logs := captureLogs(t)

	bad := newReg(t, testSpec("bad", func(s *tasks.TaskSpec) { s.Cron = "every 1s" }))
	_, err := NewCronScheduler(bad, nil, nil, NewListener(1), "node-1")
	assert.ErrorContains(t, err, "register cron task bad")

	off := newReg(t, testSpec("off", func(s *tasks.TaskSpec) { s.Enabled = false; s.Cron = "every 1s" }))
	s, err := NewCronScheduler(off, nil, nil, NewListener(1), "node-1")
	require.NoError(t, err)
	assert.Empty(t, s.cron.Entries(), "禁用任务不注册 cron 条目")

	on := newReg(t,
		testSpec("tick", func(s *tasks.TaskSpec) { s.Cron = "@every 30s"; s.Retries = 2 }),
		testSpec("batch", func(s *tasks.TaskSpec) { s.Cron = "* * * * *"; s.Durable = true; s.Factory = fixedFactory{} }),
	)
	s, err = NewCronScheduler(on, nil, nil, NewListener(1), "node-1")
	require.NoError(t, err)
	assert.Len(t, s.cron.Entries(), 2)
	assert.Contains(t, logs(), `msg="schedule: cron task registered" resource=tick cron="@every 30s" durable=false retries=2`)
	assert.Contains(t, logs(), `resource=batch cron="* * * * *" durable=true`)
	assert.Equal(t, "cron", s.Name())
}

// TestCronFireEmitsEveryTick 断言触发侧不做防重：每次 tick 都发事件，连发两次
// 得到两个事件。多节点防重在 HandleEvent 的角色门禁，不在 fire。
func TestCronFireEmitsEveryTick(t *testing.T) {
	l := NewListener(4)
	reg := newReg(t, testSpec("tick", func(s *tasks.TaskSpec) { s.Cron = "@every 30s" }))
	ts, ok := reg.Get("tick")
	require.True(t, ok)
	s := &CronScheduler{listener: l, reg: reg, node: "node-2"}

	s.fire(ts)
	s.fire(ts)
	require.Len(t, l.ch, 2, "每次 tick 都发事件")
	assert.Equal(t, CronEvent{Resource: "tick"}, <-l.ch)
	assert.Equal(t, CronEvent{Resource: "tick"}, <-l.ch)
}

// otherEvent 是 CronEvent 之外的事件类型（封闭集合外的本地测试类型）。
type otherEvent struct{}

func (otherEvent) event() {}

// TestCronHandleEvent 断言到点事件的分流：未注册资源与非 cron 事件只记
// 日志；factory 出错不落表；非 Durable 直发不落表；Durable 经 factory 生成
// 批次落表，随后按本批资源认领发布。
func TestCronHandleEvent(t *testing.T) {
	logs := captureLogs(t)
	ctx := context.Background()
	repo := &fakeRepo{}
	disc := &fakeDiscoverer{}
	rt := newTestRuntime(t, disc)
	reg := newReg(t,
		testSpec("direct", func(s *tasks.TaskSpec) { s.Cron = "@every 30s"; s.Payload = json.RawMessage(`{"n":1}`) }),
		testSpec("batch", func(s *tasks.TaskSpec) {
			s.Cron, s.Durable = "* * * * *", true
			s.Factory = fixedFactory{rows: []*states.TaskPersistent{row("batch", "b:1", 11), row("batch", "b:2", 12)}}
		}),
		testSpec("broken", func(s *tasks.TaskSpec) {
			s.Cron, s.Durable = "* * * * *", true
			s.Factory = fixedFactory{err: errors.New("factory down")}
		}),
	)
	s := &CronScheduler{
		listener: NewListener(1), reg: reg, disp: rt.disp, node: "node-1",
		pub: rt.publisher(repo, reg),
	}

	s.HandleEvent(ctx, CronEvent{Resource: "missing"})
	s.HandleEvent(ctx, otherEvent{})
	s.HandleEvent(ctx, CronEvent{Resource: "broken"})
	assert.Empty(t, repo.created, "未注册 / 非 cron 事件 / factory 出错都不落表")
	assert.Contains(t, logs(), "event for unregistered resource")
	assert.Contains(t, logs(), "unexpected event type")
	assert.Contains(t, logs(), "failed to generate task batch")

	s.HandleEvent(ctx, CronEvent{Resource: "direct"})
	assert.Empty(t, repo.created, "非 Durable 直发不落表")
	assert.Contains(t, logs(), `msg="schedule: stateless task dispatched" resource=direct`)
	assert.Equal(t, 1, disc.calls, "节点表只取一次：角色查询取到后，直发命中缓存")

	s.HandleEvent(ctx, CronEvent{Resource: "batch"})
	assert.Equal(t, []string{"batch", "batch"}, resourcesOf(repo.created))
	require.Len(t, repo.claims, 1)
	assert.Equal(t, []string{"batch"}, repo.claims[0].Resources, "落表后按本批资源的集合认领发布")
	assert.Contains(t, logs(), `msg="schedule: cron batch processed" resource=batch count=2`)
}

// countingFactory 记录 Generate 的调用次数，供「非 LEADER 不跑 factory」断言。
type countingFactory struct{ calls int }

func (f *countingFactory) Generate(context.Context, int) ([]tasks.DispatchableTask, error) {
	f.calls++
	return nil, nil
}

// TestCronHandleEventRoleGate 断言定时事件的角色门禁（D11）：LEADER 照常处理；
// CANDIDATE 与 FOLLOWER 忽略事件——不跑 factory、不直发；本节点不在节点表内、
// 发现服务出错时丢弃本次 tick 并告警。
func TestCronHandleEventRoleGate(t *testing.T) {
	ctx := context.Background()
	newScheduler := func(t *testing.T, disc *fakeDiscoverer) (*CronScheduler, *countingFactory, *fakeRepo, *testRuntime) {
		t.Helper()
		repo := &fakeRepo{}
		factory := &countingFactory{}
		reg := newReg(t,
			testSpec("direct", func(s *tasks.TaskSpec) { s.Cron = "@every 30s" }),
			testSpec("batch", func(s *tasks.TaskSpec) {
				s.Cron, s.Durable, s.Factory = "* * * * *", true, factory
			}),
		)
		rt := newTestRuntime(t, disc)
		s := &CronScheduler{
			listener: NewListener(1), reg: reg, disp: rt.disp, node: "node-1",
			pub: rt.publisher(repo, reg),
		}
		return s, factory, repo, rt
	}
	directQueueLen := func(t *testing.T, rt *testRuntime) int64 {
		t.Helper()
		n, err := rt.rdb.LLen(ctx, dispatch.QueueName("direct", "node-1")).Result()
		require.NoError(t, err)
		return n
	}

	t.Run("LEADER 照常处理", func(t *testing.T) {
		s, factory, _, rt := newScheduler(t, &fakeDiscoverer{})

		s.HandleEvent(ctx, CronEvent{Resource: "batch"})
		s.HandleEvent(ctx, CronEvent{Resource: "direct"})
		assert.Equal(t, 1, factory.calls)
		assert.Equal(t, int64(1), directQueueLen(t, rt), "直发进入本节点队列")
	})

	for _, role := range []string{dispatch.RoleCandidate, dispatch.RoleFollower} {
		t.Run(role, func(t *testing.T) {
			logs := captureLogs(t)
			s, factory, repo, rt := newScheduler(t, &fakeDiscoverer{role: role})

			s.HandleEvent(ctx, CronEvent{Resource: "batch"})
			s.HandleEvent(ctx, CronEvent{Resource: "direct"})
			assert.Zero(t, factory.calls, "非 LEADER 不跑 factory")
			assert.Empty(t, repo.created, "非 LEADER 不落表")
			assert.Zero(t, directQueueLen(t, rt), "非 LEADER 不直发")
			assert.Contains(t, logs(), `msg="schedule: cron event ignored" resource=direct node=node-1 role=`+role)
			assert.NotContains(t, logs(), "cron event dropped", "忽略是正常路径，不告警")
		})
	}

	t.Run("本节点不在节点表内", func(t *testing.T) {
		logs := captureLogs(t)
		s, factory, repo, _ := newScheduler(t, &fakeDiscoverer{omitLocal: true})

		s.HandleEvent(ctx, CronEvent{Resource: "batch"})
		assert.Zero(t, factory.calls)
		assert.Empty(t, repo.created)
		assert.Contains(t, logs(), `msg="schedule: cron event dropped" resource=batch node=node-1 reason=role_unknown`)
		assert.Contains(t, logs(), "node-1 is not in the cluster node table")
	})

	t.Run("发现服务出错", func(t *testing.T) {
		logs := captureLogs(t)
		s, factory, repo, rt := newScheduler(t, &fakeDiscoverer{err: errors.New("dm down")})

		s.HandleEvent(ctx, CronEvent{Resource: "direct"})
		assert.Zero(t, factory.calls)
		assert.Empty(t, repo.created)
		assert.Zero(t, directQueueLen(t, rt))
		assert.Contains(t, logs(), `msg="schedule: cron event dropped" resource=direct node=node-1 reason=role_unknown`)
		assert.Contains(t, logs(), "dm down")
	})
}

// TestPublisherDispatch 断言一批 factory 产物的发布：持久化任务落表后按
// 资源集合认领；幂等键命中已有行的产物记「复用已有行」；无状态 Signature
// 直发进入执行框架。
func TestPublisherDispatch(t *testing.T) {
	logs := captureLogs(t)
	ctx := context.Background()
	repo := &fakeRepo{existing: map[string]*states.TaskPersistent{"b:2": row("batch", "b:2", 900)}}
	rt := newTestRuntime(t, &fakeDiscoverer{})
	p := rt.publisher(repo, newReg(t, testSpec("batch", func(s *tasks.TaskSpec) { s.Durable = true })))

	p.Dispatch(ctx, []tasks.DispatchableTask{
		{Task: row("batch", "b:1", 100)},
		{Task: row("batch", "b:2", 101)}, // 幂等键 b:2 已有行 900
		{Sig: directSig("direct", "stateless_direct_1")},
	})

	assert.Equal(t, []string{"batch", "batch"}, resourcesOf(repo.created))
	assert.Contains(t, logs(), `msg="schedule: task row persisted" resource=batch task_id=100 phase=pending`)
	assert.Contains(t, logs(),
		`msg="schedule: duplicate batch item reuses persisted row" resource=batch task_id=900 generated_task_id=101 phase=pending`)
	assert.Contains(t, logs(), `msg="schedule: publish batch processed" tasks=3 persisted=2 stateless=1 failed=0`)
	require.Len(t, repo.claims, 1)
	assert.Equal(t, []string{"batch"}, repo.claims[0].Resources)
	assert.Equal(t, "node-1", repo.claims[0].Node)

	state, err := rt.server.GetBackend().GetState(ctx, "stateless_direct_1")
	require.NoError(t, err)
	assert.Equal(t, queue.StatePending, state.State, "直发的 Signature 已进入执行框架")
}

// TestPublisherDispatchFailures 断言发布失败不中断整批：落表失败与直发失败
// 各记一条错误并计入 failed；认领出错记错误后返回。
func TestPublisherDispatchFailures(t *testing.T) {
	logs := captureLogs(t)
	ctx := context.Background()
	rt := newTestRuntime(t, &fakeDiscoverer{err: errors.New("dm down")})
	reg := newReg(t, testSpec("batch", func(s *tasks.TaskSpec) { s.Durable = true }))

	repo := &fakeRepo{failCreate: errors.New("db down")}
	rt.publisher(repo, reg).Dispatch(ctx, []tasks.DispatchableTask{
		{Task: row("batch", "b:1", 100)},
		{Sig: directSig("direct", "stateless_direct_2")},
	})
	assert.Contains(t, logs(), "failed to persist task row")
	assert.Contains(t, logs(), "failed to dispatch stateless task")
	assert.Contains(t, logs(), "tasks=2 persisted=0 stateless=0 failed=2")
	// 没有成功落表的资源：资源集合为空，按恢复通道语义收敛为全部启用资源
	require.Len(t, repo.claims, 1)
	assert.Equal(t, []string{"batch"}, repo.claims[0].Resources)

	failing := &fakeRepo{failClaimPending: errors.New("claim down")}
	rt.publisher(failing, reg).Dispatch(ctx, []tasks.DispatchableTask{{Task: row("batch", "b:1", 101)}})
	assert.Contains(t, logs(), "failed to claim pending tasks")
}

// TestDispatchPending 断言认领发布的各条路径：无待发布行直接返回；组装失败
// 与发布失败都把行退回 pending；账本失败不阻断；确认失败不回退（回退会
// 重复执行，交由对账按终态收敛）；认领出错只记错误。
func TestDispatchPending(t *testing.T) {
	ctx := context.Background()
	echo := func(t *testing.T) (*fakeRepo, *Publisher, *fakeDiscoverer) {
		t.Helper()
		repo := &fakeRepo{}
		disc := &fakeDiscoverer{}
		rt := newTestRuntime(t, disc)
		return repo, rt.publisher(repo, newReg(t, testSpec("echo", nil))), disc
	}

	t.Run("无待发布行直接返回", func(t *testing.T) {
		logs := captureLogs(t)
		repo, p, _ := echo(t)
		p.DispatchPending(ctx, []string{"echo"})
		require.Len(t, repo.claims, 1)
		assert.Equal(t, defaultDispatchBatch, repo.claims[0].Batch)
		assert.Empty(t, repo.confirm)
		assert.Contains(t, logs(), "no pending tasks to dispatch")
	})

	t.Run("资源未注册：组装失败即回 pending", func(t *testing.T) {
		repo, p, disc := echo(t)
		repo.pending = []*states.TaskPersistent{row("ghost", "g:1", 1)}
		p.DispatchPending(ctx, nil)
		assert.Equal(t, []int64{1}, repo.requeued)
		assert.Empty(t, repo.confirm)
		assert.Zero(t, disc.calls, "组装失败不触达路由")
	})

	t.Run("发布失败：回 pending 等下一轮", func(t *testing.T) {
		repo := &fakeRepo{pending: []*states.TaskPersistent{row("echo", "e:1", 2), row("echo", "e:2", 3)}}
		rt := newTestRuntime(t, &fakeDiscoverer{err: errors.New("dm down")})
		rt.publisher(repo, newReg(t, testSpec("echo", nil))).DispatchPending(ctx, nil)
		assert.Equal(t, []int64{2, 3}, repo.requeued)
		assert.Empty(t, repo.confirm)
	})

	t.Run("账本失败不阻断发布", func(t *testing.T) {
		logs := captureLogs(t)
		repo, p, _ := echo(t)
		repo.pending = []*states.TaskPersistent{row("echo", "e:3", 4)}
		dead := testutil.Miniredis(t)
		require.NoError(t, dead.Close())
		p.ledger = states.NewLedger(dead, "")
		p.DispatchPending(ctx, nil)
		assert.Empty(t, repo.requeued)
		require.Len(t, repo.confirm, 1)
		assert.Equal(t, []int64{4}, repo.confirm[0])
		assert.Contains(t, logs(), "failed to record task in ledger")
	})

	t.Run("确认失败不回退已发布的行", func(t *testing.T) {
		logs := captureLogs(t)
		repo, p, _ := echo(t)
		repo.pending = []*states.TaskPersistent{row("echo", "e:4", 5)}
		repo.failConfirm = errors.New("confirm down")
		p.DispatchPending(ctx, nil)
		assert.Empty(t, repo.requeued)
		assert.Contains(t, logs(), "failed to confirm dispatched tasks")
	})

	t.Run("重派失败只记错误", func(t *testing.T) {
		logs := captureLogs(t)
		repo, p, _ := echo(t)
		repo.pending = []*states.TaskPersistent{row("ghost", "g:2", 6)}
		repo.failRequeue = errors.New("requeue down")
		p.DispatchPending(ctx, nil)
		assert.Equal(t, []int64{6}, repo.requeued)
		assert.Contains(t, logs(), "failed to requeue task")
	})
}

// recordingHandler 把收到的事件名送入通道（并发安全），可按需 panic。
type recordingHandler struct {
	name  string
	seen  chan<- string
	panic bool
}

func (h recordingHandler) Name() string { return h.name }

func (h recordingHandler) HandleEvent(_ context.Context, ev Event) {
	if h.panic {
		panic("handler exploded")
	}
	h.seen <- h.name + ":" + eventName(ev)
}

// TestListener 断言事件总线：缓冲 <=0 取缺省；缓冲满即丢弃；单个 handler
// panic 不影响循环与其余 handler；ctx 取消后退出。
func TestListener(t *testing.T) {
	assert.Equal(t, defaultListenerBuffer, cap(NewListener(0).ch))

	full := NewListener(1)
	assert.True(t, full.Emit(CronEvent{Resource: "a"}))
	assert.False(t, full.Emit(CronEvent{Resource: "b"}), "缓冲满即丢弃")

	seen := make(chan string, 4)
	l := NewListener(4)
	l.Register(recordingHandler{name: "boom", seen: seen, panic: true})
	l.Register(recordingHandler{name: "calm", seen: seen})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()

	require.True(t, l.Emit(CronEvent{Resource: "x"}))
	select {
	case got := <-seen:
		assert.Equal(t, "calm:cron:x", got, "前一个 handler panic 后仍然分发")
	case <-time.After(2 * time.Second):
		t.Fatal("事件未被分发")
	}

	cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("事件循环未随 ctx 取消退出")
	}
}

// TestPublisherResourceSummary 断言启动日志用的资源名列表按字典序输出。
func TestPublisherResourceSummary(t *testing.T) {
	assert.Equal(t, []string{"a", "b"}, resourceNames([]*tasks.TaskSpec{{Resource: "b"}, {Resource: "a"}}))
	assert.Empty(t, resourceNames(nil))
	assert.Equal(t, "cron:x", eventName(CronEvent{Resource: "x"}))
	assert.Equal(t, fmt.Sprintf("%T", otherEvent{}), eventName(otherEvent{}))
}
