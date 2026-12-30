package states

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/internal/testutil"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states/ent"
	"github.com/improvtrace/stateflux/states/ent/taskpersistent"
)

// fakeDispatcher 记录 DispatchPending 调用（PendingDispatcher 假实现）。
type fakeDispatcher struct {
	calls int
	types [][]string
}

func (f *fakeDispatcher) DispatchPending(_ context.Context, types []string) {
	f.calls++
	f.types = append(f.types, types)
}

// failingBackend 只重写 GetState 并返回错误：覆盖对账的 backend 查询失败
// 分支（reconcile 只触达 GetState，其余方法不会被调用）。
type failingBackend struct {
	queue.Backend
	err error
}

func (f *failingBackend) GetState(context.Context, string) (*queue.TaskState, error) {
	return nil, f.err
}

// recHarness 是对账测试装配：sqlite repo + miniredis 上的真 RedisBackend 与
// Ledger，grace 取短值。超时判定由回拨 updated_at 驱动（认领/确认会刷新
// updated_at，因此回拨必须在阶段推进之后），无需真实等待。
type recHarness struct {
	r       *Reconciler
	repo    TaskPersistentRepo
	client  *ent.Client
	backend queue.Backend
	ledger  *Ledger
	pub     *fakeDispatcher
}

func newRecHarness(t *testing.T) *recHarness {
	t.Helper()
	repo, client := newSQLiteRepo(t)
	h := &recHarness{
		repo:    repo,
		client:  client,
		backend: queue.NewRedisBackendWithClient(&queue.Config{}, testutil.Miniredis(t)),
		pub:     &fakeDispatcher{},
	}
	h.ledger = NewLedger(testutil.Miniredis(t), "")
	h.r = NewReconciler(h.repo, h.backend, h.ledger, h.pub, time.Second, 50*time.Millisecond)
	return h
}

// seedRow 落一行指定 ID 的 pending 任务，fn 推进阶段（认领/确认/写 backend
// 状态），最后把 updated_at 回拨 2 分钟越过超时判定。
func (h *recHarness) seedRow(t *testing.T, id int64, fn func(ctx context.Context, id int64)) {
	t.Helper()
	ctx := context.Background()
	r := row("echo", "")
	r.Id = id
	created, err := h.repo.Create(ctx, r)
	require.NoError(t, err)
	require.Equal(t, id, created.Id)
	if fn != nil {
		fn(ctx, id)
	}
	past := time.Now().Add(-2 * time.Minute)
	_, err = h.client.TaskPersistent.Update().
		Where(taskpersistent.IDEQ(id)).SetUpdatedAt(past).Save(ctx)
	require.NoError(t, err)
}

func (h *recHarness) get(t *testing.T, id int64) *TaskPersistent {
	t.Helper()
	got, err := h.repo.Get(context.Background(), id)
	require.NoError(t, err)
	return got
}

func TestReconcileSettlesSucceeded(t *testing.T) {
	h := newRecHarness(t)
	ctx := context.Background()

	h.seedRow(t, 3001, func(ctx context.Context, id int64) {
		_, ok, err := h.repo.Claim(ctx, id, "node-1")
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, h.repo.MarkDispatched(ctx, []int64{id}))
		// backend 已有成功终态（任务执行完，表行卡在 dispatched）
		require.NoError(t, h.backend.SetStateSuccess(ctx, &queue.Signature{UUID: SignatureUUID(id)}, nil))
		require.NoError(t, h.ledger.Record(ctx, SignatureUUID(id), id))
	})

	h.r.ReconcileOnce(ctx)

	got := h.get(t, 3001)
	assert.Equal(t, TaskPhaseTerminal, got.Phase)
	assert.Equal(t, TaskOutcomeSucceeded, got.Outcome)
	// 终态落表后清账本
	_, err := h.ledger.TaskID(ctx, SignatureUUID(3001))
	assert.ErrorIs(t, err, ErrNotFound)
	assert.GreaterOrEqual(t, h.pub.calls, 1, "每轮对账都触发 pending 重派")
}

func TestReconcileSettlesFailed(t *testing.T) {
	h := newRecHarness(t)
	ctx := context.Background()

	h.seedRow(t, 3002, func(ctx context.Context, id int64) {
		_, ok, err := h.repo.Claim(ctx, id, "node-1")
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, h.backend.SetStateFailure(ctx, &queue.Signature{UUID: SignatureUUID(id)}, "boom: division by zero"))
	})

	h.r.ReconcileOnce(ctx)

	got := h.get(t, 3002)
	assert.Equal(t, TaskPhaseTerminal, got.Phase)
	assert.Equal(t, TaskOutcomeFailed, got.Outcome)
	assert.Equal(t, "boom: division by zero", got.ErrorSummary, "backend 的错误串写入 error_summary")
}

func TestReconcileRequeuesMissingState(t *testing.T) {
	h := newRecHarness(t)
	ctx := context.Background()

	// backend 无记录（Redis 丢失）：回 pending，由恢复通道重派
	h.seedRow(t, 3003, func(ctx context.Context, id int64) {
		_, ok, err := h.repo.Claim(ctx, id, "node-1")
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, h.repo.MarkDispatched(ctx, []int64{id}))
	})

	h.r.ReconcileOnce(ctx)

	got := h.get(t, 3003)
	assert.Equal(t, TaskPhasePending, got.Phase)
	assert.Equal(t, TaskOutcomeUnset, got.Outcome)
}

func TestReconcileRequeuesOnBackendError(t *testing.T) {
	repo, client := newSQLiteRepo(t)
	backend := &failingBackend{err: errors.New("redis down")}
	pub := &fakeDispatcher{}
	r := NewReconciler(repo, backend, NewLedger(testutil.Miniredis(t), ""), pub, time.Second, 50*time.Millisecond)

	ctx := context.Background()
	rw := row("echo", "")
	rw.Id = 3004
	created, err := repo.Create(ctx, rw)
	require.NoError(t, err)
	_, ok, err := repo.Claim(ctx, created.Id, "node-1")
	require.NoError(t, err)
	require.True(t, ok)
	// 认领刷新过 updated_at，回拨后再对账
	_, err = client.TaskPersistent.Update().
		Where(taskpersistent.IDEQ(created.Id)).
		SetUpdatedAt(time.Now().Add(-2 * time.Minute)).Save(ctx)
	require.NoError(t, err)

	r.ReconcileOnce(ctx)

	got, err := repo.Get(ctx, created.Id)
	require.NoError(t, err)
	assert.Equal(t, TaskPhasePending, got.Phase, "backend 查询失败同样回 pending")
	assert.GreaterOrEqual(t, pub.calls, 1)
}

func TestReconcileSkipsFreshRows(t *testing.T) {
	h := newRecHarness(t)
	ctx := context.Background()

	// 新鲜行（认领刷新过 updated_at，在 grace/预算内）不对账、不收敛
	r := row("echo", "")
	r.Id = 3005
	created, err := h.repo.Create(ctx, r)
	require.NoError(t, err)
	_, ok, err := h.repo.Claim(ctx, created.Id, "node-1")
	require.NoError(t, err)
	require.True(t, ok)

	h.r.ReconcileOnce(ctx)

	got := h.get(t, created.Id)
	assert.Equal(t, TaskPhaseDispatching, got.Phase, "新鲜行保持 dispatching")
}

func TestReconcileNotifiesDispatcherAlways(t *testing.T) {
	h := newRecHarness(t)

	// 空表：重派通道仍被触发（pending 行带走的唯一出口，见 D14）
	h.r.ReconcileOnce(context.Background())
	assert.Equal(t, 1, h.pub.calls)
	assert.Equal(t, [][]string{nil}, h.pub.types, "重派资源集合为空 = 全部启用资源")
}

// failingRepo 让终态写入或 requeue 失败（其余方法沿用 harness 的真实 repo）：
// 覆盖对账落终态 / requeue 出错时只记日志与指标、不中断本轮对账的分支。
type failingRepo struct {
	TaskPersistentRepo
	failTerminal bool
	failRequeue  bool
}

func (f *failingRepo) MarkTerminal(ctx context.Context, id int64, outcome TaskOutcome, summary string, version int64) (bool, error) {
	if f.failTerminal {
		return false, errors.New("db down")
	}
	return f.TaskPersistentRepo.MarkTerminal(ctx, id, outcome, summary, version)
}

func (f *failingRepo) Requeue(ctx context.Context, id int64, version int64) error {
	if f.failRequeue {
		return errors.New("db down")
	}
	return f.TaskPersistentRepo.Requeue(ctx, id, version)
}

// selectiveBackend 只对指定 UUID 的状态查询报错，其余交给内层 backend。
type selectiveBackend struct {
	queue.Backend
	failUUID string
}

func (b *selectiveBackend) GetState(ctx context.Context, uuid string) (*queue.TaskState, error) {
	if uuid == b.failUUID {
		return nil, errors.New("redis down")
	}
	return b.Backend.GetState(ctx, uuid)
}

// signalDispatcher 把每次重派通知变成信号（并发安全，供异步循环的测试）。
type signalDispatcher struct{ notified chan struct{} }

func (s *signalDispatcher) DispatchPending(context.Context, []string) {
	s.notified <- struct{}{}
}

// TestReconcileWriteErrorsAreNonFatal 断言终态写入与 requeue 失败都不 panic、
// 不中断本轮对账：恢复通道照常触发，行停留在原阶段等下一轮再收敛。三条
// 在途行分别走终态落表、无状态重派、backend 出错重派三条收敛路径。
func TestReconcileWriteErrorsAreNonFatal(t *testing.T) {
	h := newRecHarness(t)
	ctx := context.Background()
	seed := func(id int64) {
		h.seedRow(t, id, func(ctx context.Context, id int64) {
			_, ok, err := h.repo.Claim(ctx, id, "node-1")
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, h.repo.MarkDispatched(ctx, []int64{id}))
		})
	}
	seed(3101) // backend 成功终态
	require.NoError(t, h.backend.SetStateSuccess(ctx, &queue.Signature{UUID: SignatureUUID(3101)}, nil))
	seed(3102) // backend 无记录
	seed(3103) // backend 查询出错
	backend := &selectiveBackend{Backend: h.backend, failUUID: SignatureUUID(3103)}

	r := NewReconciler(&failingRepo{TaskPersistentRepo: h.repo, failTerminal: true, failRequeue: true},
		backend, h.ledger, h.pub, time.Second, 50*time.Millisecond)
	assert.NotPanics(t, func() { r.ReconcileOnce(ctx) })
	assert.GreaterOrEqual(t, h.pub.calls, 1, "写入失败不阻断恢复通道")
	for _, id := range []int64{3101, 3102, 3103} {
		assert.Equal(t, TaskPhaseDispatched, h.get(t, id).Phase, "行 %d 停留在原阶段等下一轮", id)
	}
}

// TestReconcilerRunStopsWithContext 断言对账循环首轮立即执行，随后 ctx 取消
// 即退出并返回取消原因。
func TestReconcilerRunStopsWithContext(t *testing.T) {
	h := newRecHarness(t)
	pub := &signalDispatcher{notified: make(chan struct{}, 16)}
	r := NewReconciler(h.repo, h.backend, h.ledger, pub, time.Hour, 50*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- r.Run(ctx) }()

	select { // 首轮立即执行，不必等一个 interval
	case <-pub.notified:
	case <-time.After(2 * time.Second):
		t.Fatal("对账循环未在启动时立即执行首轮")
	}
	cancel()
	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("对账循环未随 ctx 取消退出")
	}
}

// TestNewReconcilerDefaults 断言间隔与宽限的非正值取缺省值。
func TestNewReconcilerDefaults(t *testing.T) {
	r := NewReconciler(nil, nil, nil, nil, 0, -time.Second)
	assert.Equal(t, 30*time.Second, r.interval)
	assert.Equal(t, 30*time.Second, r.grace)
}
