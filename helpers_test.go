package schedule

// 测试替身与装配，scheduler_test.go 与 entry_test.go 共用。需要真实发布路径
// 的用例用 miniredis 上的真 queue.Server + dispatcher；落表走内存假 repo。

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/internal/testutil"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
)

// okHandler / failHandler 满足 handler 签名约定。
func okHandler(string, int64) error { return nil }

func failHandler(string, int64) error { return errors.New("boom") }

// testSpec 构造一个启用的合法任务定义（handler 名 = 资源名），mutate 可调整。
func testSpec(resource string, mutate func(*tasks.TaskSpec)) *tasks.TaskSpec {
	ts := &tasks.TaskSpec{Resource: resource, Enabled: true, Handler: okHandler}
	if mutate != nil {
		mutate(ts)
	}
	return ts
}

// newReg 以给定任务定义构造注册表。
func newReg(t *testing.T, specs ...*tasks.TaskSpec) *tasks.Registry {
	t.Helper()
	reg, err := tasks.NewRegistry(specs...)
	require.NoError(t, err)
	return reg
}

// captureLogs 把进程级 logger 换成写入缓冲区的 DEBUG handler，返回读取函数，
// 测试结束后恢复。这些路径的可见产出只有日志与指标，日志是断言依据。
func captureLogs(t *testing.T) func() string {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() string { return buf.String() }
}

// terminalWrite 是一次终态回写。
type terminalWrite struct {
	id      int64
	outcome states.TaskOutcome
	summary string
}

// fakeRepo 是内存任务表：记录落表 / 认领 / 重派 / 确认 / 终态调用，并可按方法
// 注入失败。未列出的方法沿用接口嵌入的 nil（被调用即 panic，说明用例触达了
// 非预期路径）。
type fakeRepo struct {
	states.TaskPersistentRepo

	existing         map[string]*states.TaskPersistent // 按幂等键预置的已有行：Create 命中时返回它
	pending          []*states.TaskPersistent          // ClaimPending 的返回
	failClaimPending error

	created  []*states.TaskPersistent
	claims   []*states.TaskPersistentClaim
	requeued []int64
	confirm  [][]int64
	terminal []terminalWrite
	ctxs     []context.Context // 终态回写收到的 ctx

	failCreate, failConfirm, failTerminal, failRequeue, failInflight error
}

func (r *fakeRepo) Create(_ context.Context, m *states.TaskPersistent) (*states.TaskPersistent, error) {
	r.created = append(r.created, m)
	if r.failCreate != nil {
		return nil, r.failCreate
	}
	if prev, ok := r.existing[m.IdempotencyKey]; ok {
		return prev, nil
	}
	row := *m
	return &row, nil
}

func (r *fakeRepo) ClaimPending(_ context.Context, cond *states.TaskPersistentClaim) ([]*states.TaskPersistent, error) {
	r.claims = append(r.claims, cond)
	return r.pending, r.failClaimPending
}

func (r *fakeRepo) MarkDispatched(_ context.Context, ids []int64) error {
	r.confirm = append(r.confirm, ids)
	return r.failConfirm
}

func (r *fakeRepo) MarkTerminal(ctx context.Context, id int64, outcome states.TaskOutcome, summary string, _ int64) (bool, error) {
	r.terminal = append(r.terminal, terminalWrite{id: id, outcome: outcome, summary: summary})
	r.ctxs = append(r.ctxs, ctx)
	return true, r.failTerminal
}

func (r *fakeRepo) Requeue(_ context.Context, id int64, _ int64) error {
	r.requeued = append(r.requeued, id)
	return r.failRequeue
}

func (r *fakeRepo) Inflight(context.Context, time.Time, int) ([]*states.TaskPersistent, error) {
	return nil, r.failInflight
}

// row 构造一行待落表任务。
func row(resource, key string, id int64) *states.TaskPersistent {
	return &states.TaskPersistent{
		Id: id, Resource: resource, IdempotencyKey: key,
		Payload: json.RawMessage(`{}`), TimeoutMs: 1000, MaxAttempts: 3,
	}
}

// resourcesOf 取一批行的资源名。
func resourcesOf(rows []*states.TaskPersistent) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.Resource
	}
	return out
}

// fixedFactory 产出固定的任务行，或返回注入的错误。
type fixedFactory struct {
	rows []*states.TaskPersistent
	err  error
}

func (f fixedFactory) Generate(context.Context, int) ([]tasks.DispatchableTask, error) {
	if f.err != nil {
		return nil, f.err
	}
	out := make([]tasks.DispatchableTask, 0, len(f.rows))
	for _, r := range f.rows {
		out = append(out, tasks.DispatchableTask{Task: r})
	}
	return out, nil
}

// directSig 构造一条无状态直发的 Signature（发布约定两参）。
func directSig(name, uuid string) *queue.Signature {
	return &queue.Signature{
		UUID: uuid,
		Name: name,
		Args: []queue.Arg{
			{Type: "string", Value: "{}"},
			{Type: "int64", Value: int64(0)},
		},
		Headers: queue.Headers{dispatch.AttributeResource: name},
	}
}

// fakeDiscoverer 是集群节点发现的内存假实现：返回单节点表，或注入的错误。
// role 是本节点在表里的角色（空 = LEADER）；omitLocal 让表里只有别的节点，
// 模拟本节点不在节点表内。
type fakeDiscoverer struct {
	err       error
	calls     int
	role      string
	omitLocal bool
}

func (d *fakeDiscoverer) ListClusterNodes(context.Context) (dispatch.ClusterNodes, error) {
	d.calls++
	if d.err != nil {
		return dispatch.ClusterNodes{}, d.err
	}
	if d.role == "" {
		d.role = dispatch.RoleLeader
	}
	nodes := []dispatch.Node{{Id: "node-1", Online: true, Role: d.role}}
	if d.omitLocal {
		nodes = []dispatch.Node{{Id: "node-2", Online: true, Role: dispatch.RoleLeader}}
	}
	return dispatch.ClusterNodes{LocalID: "node-1", Nodes: nodes}, nil
}

// testRuntime 是 miniredis 上的执行框架装配：真 queue.Server 与 dispatcher，
// 供需要真实发布路径的用例。不启动 worker，因此不装信号处理器。
type testRuntime struct {
	rdb    redis.UniversalClient
	server *queue.Server
	disp   *dispatch.Dispatcher
}

func newTestRuntime(t *testing.T, d dispatch.ExtClusterDiscoverer) *testRuntime {
	t.Helper()
	rdb := testutil.Miniredis(t)
	cnf := &queue.Config{DefaultQueue: dispatch.QueueName("default", "node-1"), NoUnixSignals: true}
	server, err := queue.NewServer(cnf,
		queue.NewRedisBrokerWithClient(cnf, rdb),
		queue.NewRedisBackendWithClient(cnf, rdb),
		queue.NewRedisLockWithClient(rdb, 1),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Shutdown() })
	return &testRuntime{rdb: rdb, server: server, disp: dispatch.New(server, d)}
}

// publisher 以给定 repo 与装配构造发布通道（账本用装配里的 miniredis）。
func (rt *testRuntime) publisher(repo states.TaskPersistentRepo, reg *tasks.Registry) *Publisher {
	return NewPublisher(repo, rt.disp, reg, states.NewLedger(rt.rdb, ""), "node-1")
}
