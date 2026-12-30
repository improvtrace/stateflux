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
)

// fakePendingDispatcher 记录重派通道的触发次数（对账每轮结束触发一次）。
type fakePendingDispatcher struct {
	mu    sync.Mutex
	calls int
}

func (f *fakePendingDispatcher) DispatchPending(context.Context, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
}

func (f *fakePendingDispatcher) getCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// newTestControlPlane 构造接真组件的控制面：fakeRepo（空表）上的对账器 +
// miniredis 上的完成事件消费者。对账间隔取 1 小时（循环只在启动时立即跑
// 一轮，测试期间不再轮询）；重派触发次数可断言接管恢复确实发生。
func newTestControlPlane(t *testing.T) (*ControlPlane, *fakePendingDispatcher) {
	t.Helper()
	repo := &fakeRepo{}
	pub := &fakePendingDispatcher{}
	reconciler := states.NewReconciler(repo, nil, states.NewLedger(testutil.Miniredis(t), ""), pub, time.Hour, time.Hour)
	consumer := completion.NewConsumer(testutil.Miniredis(t), "node-1", func(context.Context, completion.Event) error { return nil }, 50*time.Millisecond)
	return NewControlPlane(reconciler, consumer), pub
}

// TestControlPlaneStartStop 断言控制面生命周期：Start 同步完成首轮对账
// （接管恢复先于消费启动），重复启动幂等；Stop 停止全部循环、控制面不再
// 运行；未运行时 Stop 是空操作。
func TestControlPlaneStartStop(t *testing.T) {
	cp, pub := newTestControlPlane(t)
	ctx := context.Background()

	cp.Start(ctx)
	assert.True(t, cp.runningLocked())
	require.GreaterOrEqual(t, pub.getCalls(), 1, "Start 同步跑完首轮对账（接管恢复）")

	first := pub.getCalls()
	cp.Start(ctx) // 重复启动幂等
	assert.Equal(t, first, pub.getCalls(), "重复启动不再触发对账")
	assert.True(t, cp.runningLocked())

	cp.Stop()
	assert.False(t, cp.runningLocked())
	cp.Stop() // 未运行时空操作
	assert.False(t, cp.runningLocked())
}

// TestRoleWatcherTransitions 断言角色驱动：只在已知角色变化时切换控制面。
// CANDIDATE/FOLLOWER standby（不启动）；成为 LEADER 即启动；交出角色即停止；
// 角色查不到保持现状且只告警一次，恢复后记 Info；同角色重复轮询不重启。
func TestRoleWatcherTransitions(t *testing.T) {
	logs := captureLogs(t)
	ctx := context.Background()
	cp, _ := newTestControlPlane(t)

	role := dispatch.RoleFollower
	var roleErr error
	w := NewRoleWatcher(func(context.Context) (string, error) {
		if roleErr != nil {
			return "", roleErr
		}
		return role, nil
	}, cp, time.Hour) // 轮询由测试手动驱动（Poll）

	w.Poll(ctx)
	assert.False(t, w.Active(), "FOLLOWER standby")
	assert.False(t, cp.runningLocked())

	role = dispatch.RoleCandidate
	w.Poll(ctx)
	assert.False(t, w.Active(), "CANDIDATE standby（热备：只跑执行面）")
	assert.False(t, cp.runningLocked())

	role = dispatch.RoleLeader
	w.Poll(ctx)
	assert.True(t, w.Active(), "成为 LEADER 即启动控制面")
	assert.True(t, cp.runningLocked())
	started := cp.runningLocked()

	role = dispatch.RoleLeader
	w.Poll(ctx)
	assert.True(t, started, "同角色重复轮询不重启")

	role = dispatch.RoleCandidate
	w.Poll(ctx)
	assert.False(t, w.Active(), "交出角色即停止控制面")
	assert.False(t, cp.runningLocked())

	roleErr = errors.New("dm down")
	w.Poll(ctx)
	assert.False(t, w.Active(), "角色查不到保持现状（调度面不因 dm 抖动停摆）")
	w.Poll(ctx)
	assert.False(t, w.Active())
	assert.Equal(t, 1, strings.Count(logs(), `msg="schedule: role unknown, control plane unchanged"`),
		"未知角色只告警一次")

	roleErr = nil
	w.Poll(ctx)
	assert.False(t, w.Active(), "恢复后角色仍是 CANDIDATE，不启动")
	assert.Contains(t, logs(), `msg="schedule: role lookup recovered" role=CANDIDATE`)
}

// TestRoleWatcherRunStopsControlPlane 断言 Run 循环：LEADER 下启动控制面，
// ctx 取消退出时停止控制面（进程停机路径）。
func TestRoleWatcherRunStopsControlPlane(t *testing.T) {
	ctx := context.Background()
	cp, _ := newTestControlPlane(t)

	role := dispatch.RoleLeader
	w := NewRoleWatcher(func(context.Context) (string, error) { return role, nil }, cp, time.Hour)

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !w.Active() {
		time.Sleep(10 * time.Millisecond)
	}
	assert.True(t, w.Active(), "Run 首轮判定即启动控制面")

	cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("角色轮询未随 ctx 取消退出")
	}
	assert.False(t, w.Active(), "退出时停止控制面")
}
