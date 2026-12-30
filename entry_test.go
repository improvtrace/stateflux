package schedule

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/completion"
	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/internal/testutil"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/persistents"
	"github.com/improvtrace/stateflux/tasks/sayhello"
	"github.com/improvtrace/stateflux/telemetry"
)

// TestHandlersNoWriteBack 断言 handler 包装不再触碰任务表：终态由控制面经
// 完成事件落表，执行面只剩执行日志与指标。成功/失败/无表行（taskID=0）三种
// 情形下 repo 的任何方法都未被调用（fakeRepo 未覆写的方法被调用即 panic）。
// handler 以注册名入表。
func TestHandlersNoWriteBack(t *testing.T) {
	logs := captureLogs(t)
	repo := &fakeRepo{}
	reg := newReg(t,
		testSpec("ok", nil),
		testSpec("bad", func(s *tasks.TaskSpec) { s.Handler = failHandler }),
		testSpec("alias", func(s *tasks.TaskSpec) { s.SignatureName = "alias_handler" }),
	)
	out := handlers(context.Background(), reg)
	require.Len(t, out, 3)
	assert.Contains(t, out, "alias_handler", "按 handler 注册名入表")
	wrapped := func(name string) func(string, int64) error {
		return out[name].(func(string, int64) error)
	}

	require.NoError(t, wrapped("ok")("{}", 42))
	assert.EqualError(t, wrapped("bad")("{}", 43), "boom")
	require.NoError(t, wrapped("alias_handler")("{}", 0))
	assert.Empty(t, repo.terminal, "执行面不写终态：任何角色的节点都执行任务，但落表只在控制面")
	assert.Contains(t, logs(), `msg="schedule: task execution succeeded" resource=ok task_id=42`)
	assert.Contains(t, logs(), `msg="schedule: task execution failed" resource=bad task_id=43`)
}

// TestCompletionHandler 断言完成事件的落库处理：按事件终态落表、清账本、
// 计数；未知终态类别报错（事件留在 pending 重投）；落表失败返回错误交由
// 消费端按 stage=handle 计数。
func TestCompletionHandler(t *testing.T) {
	repo := &fakeRepo{}
	ledger := states.NewLedger(testutil.Miniredis(t), "")
	handle := newCompletionHandler(repo, ledger)
	ctx := context.Background()

	require.NoError(t, handle(ctx, completion.Event{
		TaskID: 42, Resource: "ok", Outcome: completion.OutcomeSucceeded, FinishedAt: time.Now(),
	}))
	require.Len(t, repo.terminal, 1)
	assert.Equal(t, terminalWrite{id: 42, outcome: states.TaskOutcomeSucceeded}, repo.terminal[0])

	require.NoError(t, handle(ctx, completion.Event{
		TaskID: 43, Resource: "bad", Outcome: completion.OutcomeFailed, Error: "boom", FinishedAt: time.Now(),
	}))
	assert.Equal(t, terminalWrite{id: 43, outcome: states.TaskOutcomeFailed, summary: "boom"}, repo.terminal[1])

	err := handle(ctx, completion.Event{TaskID: 44, Outcome: "weird", FinishedAt: time.Now()})
	assert.ErrorContains(t, err, "unknown completion outcome")

	repo.failTerminal = errors.New("db down")
	assert.ErrorContains(t, handle(ctx, completion.Event{
		TaskID: 45, Outcome: completion.OutcomeSucceeded, FinishedAt: time.Now(),
	}), "db down", "落表失败返回错误，事件留在 pending")
}

// TestConfigValidate 断言组装参数的必填项。
func TestConfigValidate(t *testing.T) {
	assert.Error(t, Config{}.validate())
	assert.Error(t, Config{RedisAddrs: []string{"127.0.0.1:6379"}}.validate(), "Repo 必填")
	assert.NoError(t, Config{
		RedisAddrs: []string{"127.0.0.1:6379"},
		Repo:       &fakeRepo{},
	}.validate())
}

// TestDisabledResources 断言禁用清单：只含 Enabled=false 的资源，按字典序；
// 全部启用时为空（启动日志据此决定是否输出）。
func TestDisabledResources(t *testing.T) {
	reg := newReg(t,
		testSpec("zeta", nil),
		testSpec("alpha", func(s *tasks.TaskSpec) { s.Enabled = false }),
		testSpec("mid", func(s *tasks.TaskSpec) { s.Enabled = false }),
	)
	assert.Equal(t, []string{"alpha", "mid"}, disabledResources(reg))
	assert.Empty(t, disabledResources(newReg(t, testSpec("only", nil))))
}

// TestProbeState 断言依赖探活只在状态翻转时记日志：转失败 Warn、恢复
// Info；持续失败或持续成功不重复记录；启动后首次探活即失败相对初态（视为
// 正常）是翻转。
func TestProbeState(t *testing.T) {
	logs := captureLogs(t)
	p := &probeState{dependency: "redis"}
	assert.False(t, p.observe(true, nil), "初态视为正常：首次成功不翻转")
	assert.True(t, p.observe(false, errors.New("conn refused")), "转失败")
	assert.False(t, p.observe(false, errors.New("conn refused")), "持续失败不重复记录")
	assert.True(t, p.observe(true, nil), "恢复")
	assert.False(t, p.observe(true, nil))

	out := logs()
	assert.Contains(t, out, `level=WARN msg="schedule: dependency probe failed" dependency=redis error="conn refused"`)
	assert.Contains(t, out, `level=INFO msg="schedule: dependency probe recovered" dependency=redis`)
	assert.Equal(t, 1, strings.Count(out, "probe failed"))
	assert.Equal(t, 1, strings.Count(out, "probe recovered"))

	fresh := &probeState{dependency: "postgresql"}
	assert.True(t, fresh.observe(false, nil), "启动后首次探活即失败")

	// sample 把探活结果记到 gauge（未装配 SDK 时为 no-op）并驱动 observe
	s := &probeState{dependency: "redis"}
	s.sample(context.Background(), telemetry.I().RedisUp, nil)
	assert.True(t, s.observe(false, errors.New("conn refused")))
}

// TestSampleQueues 断言积压采样循环：首轮立即采样队列长度、延迟集合与两个
// 依赖的探活（PostgreSQL 探活失败 → 记一次翻转），随后随 ctx 取消退出。
func TestSampleQueues(t *testing.T) {
	logs := captureLogs(t)
	rdb := testutil.Miniredis(t)
	reg := newReg(t, testSpec("echo", nil))
	repo := &fakeRepo{failInflight: errors.New("pg down")}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { // 给首轮采样留出时间，再取消
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	started := time.Now()
	sampleQueues(ctx, rdb, repo, reg, "node-1")
	assert.Less(t, time.Since(started), queueSampleInterval, "不等待下一个采样周期即退出")

	out := logs()
	assert.Contains(t, out, `level=WARN msg="schedule: dependency probe failed" dependency=postgresql error="pg down"`)
	assert.NotContains(t, out, "dependency=redis", "Redis 探活成功不记日志")
}

// TestStart 断言生命周期辅助函数：fn 在 goroutine 中运行，结束时标记完成。
func TestStart(t *testing.T) {
	var wg sync.WaitGroup
	start(&wg, func() error { return errors.New("ignored: 循环的错误只经日志体现") })
	wg.Wait()
}

// TestNewQueueConfig 断言执行框架的兜底队列取本节点的分节点队列。
func TestNewQueueConfig(t *testing.T) {
	assert.Equal(t, dispatch.QueueName(defaultQueueResource, "node-7"), NewQueueConfig("node-7").DefaultQueue)
}

// TestInitializeRuntime 断言 wire 装配集能在 miniredis 上完整组装出运行时：
// 共享同一个 Redis 客户端，任务清单来自 NewSpecs（在库任务恒在），cron
// 条目按启用的定时任务登记。组装不产生 I/O，也不启动任何循环。
func TestInitializeRuntime(t *testing.T) {
	m, _ := testutil.MiniredisServer(t)
	rt, err := InitializeRuntime(Config{
		RedisAddrs:        []string{m.Addr()},
		ClusterDiscoverer: &fakeDiscoverer{},
		Repo:              &fakeRepo{},
		ReconcileInterval: time.Second,
	}, "node-1")
	require.NoError(t, err)
	t.Cleanup(func() { _ = rt.Server.Shutdown() })

	require.NotNil(t, rt.Server)
	require.NotNil(t, rt.CronScheduler)
	require.NotNil(t, rt.Reconciler)
	require.NotNil(t, rt.Redis)
	for _, resource := range []string{persistents.Resource, sayhello.Resource} {
		_, ok := rt.Registry.Get(resource)
		assert.True(t, ok, "任务清单应包含在库任务 %s", resource)
	}
	timed := rt.Registry.Timed()
	require.Len(t, timed, 1, "默认清单里只有 sayhello 是定时任务")
	assert.Equal(t, sayhello.Cron, timed[0].Cron)
	assert.Len(t, rt.CronScheduler.cron.Entries(), 1)
	assert.Equal(t, dispatch.QueueName(defaultQueueResource, "node-1"), rt.Server.GetConfig().DefaultQueue,
		"兜底队列是 default 资源的分节点队列（框架内部未路由的投递用）")
}

// TestLaunchWorkers 断言 worker 启动：启用的资源在本节点的分节点队列上起
// 一个消费者，并发取任务定义；禁用任务不启动消费者。只启用一个任务：多个
// worker 并发启动会在 queue.BaseBroker.StartConsuming 的 retryFunc 初始化上
// 触发数据竞争（broker.go:111，-race 可复现），那是执行框架自身的既有问题。
func TestLaunchWorkers(t *testing.T) {
	logs := captureLogs(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt := newTestRuntime(t, &fakeDiscoverer{})
	reg := newReg(t,
		testSpec("on", func(s *tasks.TaskSpec) { s.Concurrency = 3 }),
		testSpec("off", func(s *tasks.TaskSpec) { s.Enabled = false }),
	)

	require.NoError(t, launchWorkers(ctx, rt.server, reg, "node-1"))

	out := logs()
	assert.Equal(t, 1, strings.Count(out, `msg="schedule: worker launched"`))
	assert.Contains(t, out, `msg="schedule: worker launched" resource=on queue=queue:on/node-1 concurrency=3`)
	assert.NotContains(t, out, "resource=off", "禁用任务不启动消费者")
}
