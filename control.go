// control.go 是控制面与角色驱动：调度侧对集群事实源的全部职责（对账循环
// 与完成事件消费）收拢为一个可整体启停的组件组（ControlPlane），由
// RoleWatcher 按运行时角色驱动——成为 LEADER 即启动，失去角色即停止。角色
// 由外部 cluster（dm）决定，经节点表缓存感知，变化至多一个缓存 TTL 生效，
// 无需重启。与 cron 的逐 tick 角色判定（D11）互补：cron 门禁防重复触发，
// 控制面启停收敛全部写职责，二者同源于 Dispatcher.LocalRole。
package schedule

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/improvtrace/stateflux/completion"
	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/telemetry"
)

// rolePollInterval 是角色轮询周期：dm 角色变化至多一个节点表缓存 TTL（10s）
// 加本周期后生效，5s 让接管在秒级完成。
const rolePollInterval = 5 * time.Second

// ControlPlane 是调度面组件组：对账（含启动接管恢复与恢复通道）+ 完成事件
// 消费。控制面活跃时本节点读写集群事实源；停止后不再写，执行面照常。
type ControlPlane struct {
	reconciler *states.Reconciler
	consumer   *completion.Consumer

	mu      sync.Mutex
	running bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewControlPlane 构造控制面。
func NewControlPlane(reconciler *states.Reconciler, consumer *completion.Consumer) *ControlPlane {
	return &ControlPlane{reconciler: reconciler, consumer: consumer}
}

// Start 启动控制面：先同步跑一轮对账（接管恢复——消化前任调度面崩溃或停止
// 时遗留的在途行），再启动对账循环与完成事件消费。重复启动幂等（角色抖动
// 或 Poll 与 Run 的衔接处重复调用）。
func (c *ControlPlane) Start(ctx context.Context) {
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	c.running, c.cancel = true, cancel
	c.mu.Unlock()
	slog.Info("schedule: control plane starting")
	telemetry.I().ControlPlaneActive.Record(ctx, 1)

	c.reconciler.ReconcileOnce(runCtx)
	c.wg.Add(2)
	go func() {
		defer c.wg.Done()
		_ = c.reconciler.Run(runCtx)
	}()
	go func() {
		defer c.wg.Done()
		_ = c.consumer.Run(runCtx)
	}()
}

// Stop 停止控制面并等待循环退出。未运行时是空操作。
func (c *ControlPlane) Stop() {
	c.mu.Lock()
	if !c.running {
		c.mu.Unlock()
		return
	}
	c.running = false
	cancel := c.cancel
	c.mu.Unlock()
	cancel()
	c.wg.Wait()
	telemetry.I().ControlPlaneActive.Record(context.Background(), 0)
	slog.Info("schedule: control plane stopped")
}

// RoleWatcher 周期查询本节点角色并驱动控制面：只在「已知角色」变化时切换
// （LEADER → 启动，其余 → 停止）；角色查不到（dm 故障、本节点不在表内）保持
// 现状——dm 抖动不应让调度面停摆，cron 仍按 D11 丢弃 tick。进入/离开未知
// 状态各记一次日志，持续期间不刷屏。
type RoleWatcher struct {
	roleFunc func(ctx context.Context) (string, error) // LocalRole 与本节点 ID 的绑定
	cp       *ControlPlane
	interval time.Duration

	ctx    context.Context // Run/Poll 的 ctx：控制面 goroutine 的生命周期来源
	role   string          // 最近一次已知角色（空 = 尚未知）
	warned bool            // 是否处于「角色未知」状态（只告警一次）
}

// NewRoleWatcher 构造角色驱动。roleFunc 是角色查询（生产装配为
// disp.LocalRole 与本节点 ID 的绑定；测试注入假实现），interval <=0 取缺省。
func NewRoleWatcher(roleFunc func(ctx context.Context) (string, error), cp *ControlPlane, interval time.Duration) *RoleWatcher {
	if interval <= 0 {
		interval = rolePollInterval
	}
	return &RoleWatcher{roleFunc: roleFunc, cp: cp, interval: interval}
}

// Poll 做一次角色判定并应用：启动路径的首次判定。LEADER 时控制面在调用
// 线程上启动——首轮对账（接管恢复）先于 worker 启动，与既有启动顺序一致。
func (w *RoleWatcher) Poll(ctx context.Context) {
	w.ctx = ctx
	w.apply(ctx)
}

// Run 周期轮询角色直到 ctx 取消；退出时停止控制面。
func (w *RoleWatcher) Run(ctx context.Context) error {
	w.ctx = ctx
	slog.Debug("schedule: role watcher started", "interval", w.interval)
	defer slog.Debug("schedule: role watcher stopped")
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		w.apply(ctx)
		select {
		case <-ctx.Done():
			w.cp.Stop()
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Active 返回控制面当前是否活跃（日志与诊断用）。
func (w *RoleWatcher) Active() bool {
	return w.cp.runningLocked()
}

// apply 取角色并按已知角色变化切换控制面。
func (w *RoleWatcher) apply(ctx context.Context) {
	role, err := w.roleFunc(ctx)
	if err != nil {
		if !w.warned {
			w.warned = true
			slog.Warn("schedule: role unknown, control plane unchanged",
				"error", err, "active", w.cp.runningLocked())
		}
		return
	}
	if w.warned {
		w.warned = false
		slog.Info("schedule: role lookup recovered", "role", role)
	}
	if w.role == role {
		return
	}
	previous := w.role
	w.role = role
	switch {
	case role == dispatch.RoleLeader:
		slog.Info("schedule: taking control plane", "role", role, "previous", previous)
		w.cp.Start(w.ctx)
	case previous == dispatch.RoleLeader:
		slog.Info("schedule: yielding control plane", "role", role, "previous", previous)
		w.cp.Stop()
	default:
		slog.Info("schedule: standby (control plane not active)", "role", role, "previous", previous)
	}
}

// runningLocked 返回控制面运行状态（日志用；单次读取，不加锁链）。
func (c *ControlPlane) runningLocked() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running
}
