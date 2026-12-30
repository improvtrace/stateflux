// Package schedule 实现基于定时触发的任务调度器：cron 到点 → listener 分发
// 事件 → CronScheduler 取 factory 批次 → publisher 落表发布 → dispatch 按
// 集群节点表路由（queue:<resource>/<node>）→ queue 执行 → 对账收敛与重派。
// 本文件是组装与生命周期入口：Config/Run 与 wire 装配集（注入器见 wire.go）。
package schedule

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/wire"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/improvtrace/stateflux/completion"
	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/persistents"
	"github.com/improvtrace/stateflux/tasks/sayhello"
	"github.com/improvtrace/stateflux/telemetry"
)

// delayedTasksKey 是 queue 框架的延迟集合 key（queue.Config 未覆盖时的缺省）：
// 队列积压采样用它统计延迟任务数。
const delayedTasksKey = "delayed_tasks"

// queueSampleInterval 是队列积压 gauge 的采样周期（README §6：积压类 gauge
// 固定周期采样，不要求每次入队/出队更新）。
const queueSampleInterval = 15 * time.Second

// Config 是调度器的组装参数，经 wire（InitializeRuntime）流入各 provider。
// Repo 由调用方提供（states.Open + states.NewTaskPersistentRepo）。任务清单
// 不在配置里：由各任务包的 ProviderSet 经 NewSpecs 汇总（DESIGN.md §4 D12）。
type Config struct {
	RedisAddrs        []string
	RedisDB           int
	ClusterDiscoverer dispatch.ExtClusterDiscoverer // 集群节点发现（dm 服务实现）：节点表与本节点 ID 来源
	Repo              states.TaskPersistentRepo
	ReconcileInterval time.Duration // 对账间隔，0 → 30s
}

// Run 装配并运行调度器，阻塞直到 ctx 取消。组件构建经 wire 完成
// （InitializeRuntime），本函数只做生命周期编排。启动顺序：装配（先经 dm
// 确认本节点 ID）→ 完成事件通道 → 首次角色判定（LEADER 即先跑接管恢复
// 对账，先于一切发布与执行；其余角色 standby，只跑执行面）→ worker →
// 事件循环/定时/角色轮询；退出顺序：ctx 取消 → 各循环退出（角色轮询退出时
// 停止控制面）→ Shutdown 停 worker。
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.validate(); err != nil {
		slog.Error("schedule: invalid runtime config", "error", err)
		return err
	}
	if cfg.ClusterDiscoverer == nil {
		return errors.New("schedule: ClusterDiscoverer is required")
	}
	discovered, err := dispatch.DiscoverClusterNodes(ctx, cfg.ClusterDiscoverer)
	if err != nil {
		slog.Error("schedule: failed to resolve local node id", "error", err)
		return err
	}
	nodeID := discovered.LocalID
	// 启动即输出集群信息：先一行概要，再逐节点一行（按 ID 排序，本节点带
	// local 标记），与其他日志同风格。
	slog.Info("schedule: cluster nodes discovered",
		"node", nodeID, "nodes", len(discovered.Nodes), "online", countOnline(discovered.Nodes))
	nodes := slices.Clone(discovered.Nodes)
	slices.SortFunc(nodes, func(a, b dispatch.Node) int { return strings.Compare(a.Id, b.Id) })
	for _, n := range nodes {
		slog.Info("schedule: cluster node",
			"node", n.Id, "name", n.Name, "role", n.Role,
			"online", n.Online, "ip", n.Ip, "local", n.Id == nodeID)
	}
	slog.Info("schedule: assembling runtime",
		"node", nodeID,
		"redis_addrs", len(cfg.RedisAddrs),
		"redis_db", cfg.RedisDB,
		"reconcile_interval", cfg.ReconcileInterval,
	)
	rt, err := InitializeRuntime(cfg, nodeID)
	if err != nil {
		return fmt.Errorf("schedule: assemble runtime: %w", err)
	}
	specs := rt.Registry.Specs()
	if len(specs) == 0 {
		return errors.New("schedule: task registry is empty")
	}
	// 后续一切调度只作用于启用的任务（TaskSpec.Enabled）：cron 条目、worker
	// 与恢复通道都以 Enabled() 为准；禁用任务的表行冻结在 pending。
	specs = rt.Registry.Enabled()
	if len(specs) == 0 {
		return errors.New("schedule: all tasks are disabled")
	}
	slog.Info("schedule: runtime assembled",
		"resources", len(specs),
		"timed_resources", len(rt.Registry.Timed()),
	)
	// 禁用任务不出现在任何调度日志里（不注册 cron、不启动 worker），单独列出，
	// 便于排查「任务为什么不执行」
	if disabled := disabledResources(rt.Registry); len(disabled) > 0 {
		slog.Debug("schedule: disabled tasks registered but not scheduled", "resources", disabled)
	}

	// 完成事件：worker 的任务终态经 Stream 送控制面落表（执行面不再写集群
	// 事实源，通道见 completion 包）。
	rt.Server.SetCompletionListener(rt.CompletionProducer.OnCompletion)

	if err := rt.Server.RegisterTasks(handlers(ctx, rt.Registry)); err != nil {
		return fmt.Errorf("schedule: register handlers: %w", err)
	}
	slog.Debug("schedule: task handlers registered", "resources", resourceNames(specs))

	// 首次角色判定先于 worker 启动：LEADER 即在启动路径上启动控制面——首轮
	// 对账（接管恢复）先于一切发布与执行；其余角色 standby，只跑执行面。
	rt.RoleWatcher.Poll(ctx)
	// 控制面 gauge 启动即落序列（与 up / *_up 的契约一致）：standby 记 0，
	// 活跃由 ControlPlane.Start 置 1；之后的翻转随角色切换由启停路径维护。
	cpActive := int64(0)
	if rt.RoleWatcher.Active() {
		cpActive = 1
	}
	telemetry.I().ControlPlaneActive.Record(ctx, cpActive)

	if err := launchWorkers(ctx, rt.Server, rt.Registry, nodeID); err != nil {
		return err
	}

	rt.Listener.Register(rt.CronScheduler)
	slog.Debug("schedule: event handler registered", "handler", rt.CronScheduler.Name())

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	start(&wg, func() error { return rt.Listener.Run(runCtx) })
	start(&wg, func() error { return rt.CronScheduler.Run(runCtx) })
	start(&wg, func() error { return rt.RoleWatcher.Run(runCtx) })
	start(&wg, func() error { sampleQueues(runCtx, rt.Redis, rt.Repo, rt.Registry, nodeID); return nil })
	slog.Info("schedule: scheduler running", "node", nodeID, "resources", len(specs),
		"control_plane", rt.RoleWatcher.Active())

	// 进程身份与存活（runtime.md：启动置一次，正常停机前置 0）；计数器
	// 预登记 0，让「无 tick」类告警从启动即可评估
	m := telemetry.I()
	m.Up.Record(runCtx, 1)
	m.StartTimeSeconds.Record(runCtx, float64(time.Now().Unix()))
	m.RuntimeInfo.Record(runCtx, 1, metric.WithAttributes(attribute.String(telemetry.LabelNode, nodeID)))
	m.Materialize(runCtx)

	<-ctx.Done()
	slog.Info("schedule: shutdown initiated", "reason", ctx.Err())
	m.Up.Record(context.Background(), 0)
	cancel()
	wg.Wait()
	slog.Debug("schedule: scheduler loops stopped")
	<-rt.Server.Shutdown().Done()
	slog.Info("schedule: shutdown complete")
	return ctx.Err()
}

// sampleQueues 周期采样（runtime.md §1.1：积压与探活按固定周期，不在业务
// 操作路径上）：队列 LLEN、延迟集合 ZCARD（全局一个 key，queue 标签记集合
// 名）、PostgreSQL/Redis 探活（失败置 0，不 panic，恢复后自动回 1）。探活
// 结果只在状态翻转时记日志（见 probeState）。随 ctx 取消退出。
func sampleQueues(ctx context.Context, rdb redis.UniversalClient, repo states.TaskPersistentRepo, reg *tasks.Registry, node string) {
	ticker := time.NewTicker(queueSampleInterval)
	defer ticker.Stop()
	m := telemetry.I()
	redisProbe := &probeState{dependency: "redis"}
	pgProbe := &probeState{dependency: "postgresql"}
	for {
		for _, ts := range reg.Enabled() {
			if n, err := rdb.LLen(ctx, dispatch.QueueName(ts.Resource, node)).Result(); err == nil {
				m.QueuePendingMessages.Record(ctx, n,
					metric.WithAttributes(attribute.String(telemetry.LabelQueue, dispatch.QueueName(ts.Resource, node))))
			}
		}
		if n, err := rdb.ZCard(ctx, delayedTasksKey).Result(); err == nil {
			m.QueueDelayedMessages.Record(ctx, n,
				metric.WithAttributes(attribute.String(telemetry.LabelQueue, delayedTasksKey)))
		}
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		redisProbe.sample(ctx, m.RedisUp, rdb.Ping(pctx).Err())
		_, err := repo.Inflight(pctx, time.Now().Add(-time.Minute), 1)
		pgProbe.sample(ctx, m.PostgresUp, err)
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// probeState 跟踪一个依赖探活的连续状态，只在翻转时记日志：探活失败每个采样
// 周期都会重复，逐次记录会刷屏，而逐次的数值已由指标（redis_up /
// postgres_up）给出。进程启动时依赖必然可用（否则装配即失败），初态视为正常。
type probeState struct {
	dependency string
	up         bool // 最近一次探活是否成功
	started    bool
}

// sample 记录一次探活结果到 gauge（成功 1、失败 0），并在状态翻转时记日志。
func (p *probeState) sample(ctx context.Context, gauge metric.Int64Gauge, err error) {
	if err == nil {
		gauge.Record(ctx, 1)
	} else {
		gauge.Record(ctx, 0)
	}
	p.observe(err == nil, err)
}

// observe 记录一次探活结果；相对上一次发生翻转时记日志（转失败 Warn、恢复
// Info），返回是否翻转。
func (p *probeState) observe(up bool, err error) bool {
	if !p.started {
		p.started, p.up = true, true
	}
	if up == p.up {
		return false
	}
	p.up = up
	if up {
		slog.Info("schedule: dependency probe recovered", "dependency", p.dependency)
	} else {
		slog.Warn("schedule: dependency probe failed", "dependency", p.dependency, "error", err)
	}
	return true
}

// resourceNames 返回按字典序排列的资源名，供启动日志稳定输出。
func resourceNames(specs []*tasks.TaskSpec) []string {
	names := make([]string, 0, len(specs))
	for _, spec := range specs {
		names = append(names, spec.Resource)
	}
	slices.Sort(names)
	return names
}

// countOnline 统计在线节点数，供启动日志的集群概要。
func countOnline(nodes []dispatch.Node) int {
	n := 0
	for _, node := range nodes {
		if node.Online {
			n++
		}
	}
	return n
}

// disabledResources 返回已注册但未启用（TaskSpec.Enabled=false）的资源名，
// 按字典序。
func disabledResources(reg *tasks.Registry) []string {
	var names []string
	for _, spec := range reg.Specs() {
		if !spec.Enabled {
			names = append(names, spec.Resource)
		}
	}
	slices.Sort(names)
	return names
}

// validate 校验组装参数的必填项。
func (c Config) validate() error {
	if c.Repo == nil || len(c.RedisAddrs) == 0 {
		return errors.New("schedule: Repo and RedisAddrs are required")
	}
	return nil
}

// start 在 goroutine 中运行 fn，结束时标记 wg 完成。
func start(wg *sync.WaitGroup, fn func() error) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = fn()
	}()
}

// launchWorkers 为每个资源在本节点的分节点队列（queue:<resource>/<node>）
// 启动一个消费者，并排空 worker 的错误通道。发布侧由 dispatch 按同一约定
// 路由，任务只会落入目标节点自己的队列。
func launchWorkers(ctx context.Context, server *queue.Server, reg *tasks.Registry, node string) error {
	specs := reg.Enabled() // 禁用任务不启动消费者（任务保留在注册表供 Get 查询）
	m := telemetry.I()
	for _, spec := range specs {
		concurrency := spec.Concurrency
		if concurrency <= 0 {
			concurrency = tasks.DefaultConcurrency
		}
		queueName := dispatch.QueueName(spec.Resource, node)
		worker := server.NewCustomQueueWorker(fmt.Sprintf("%s@%s", spec.Resource, node), concurrency, queueName)
		// 每个 worker 独立错误通道：错误可按 resource 归属（指标与日志）；
		// 正常停机的 ErrWorkerQuitGracefully 不计错误
		errCh := make(chan error, 4)
		worker.LaunchAsync(errCh)
		res := spec.Resource
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case err := <-errCh:
					if err != nil && !errors.Is(err, queue.ErrWorkerQuitGracefully) {
						m.WorkerErrorsTotal.Add(ctx, 1, metric.WithAttributes(resAttr(res)))
						slog.Error("schedule: worker exited with error", "resource", res, "error", err)
					}
				}
			}
		}()
		resNode := metric.WithAttributes(resAttr(res), attribute.String(telemetry.LabelNode, node))
		m.Workers.Record(ctx, 1, resNode)
		m.WorkerConcurrency.Record(ctx, int64(concurrency), metric.WithAttributes(resAttr(res)))
		slog.Info("schedule: worker launched", "resource", spec.Resource, "queue", queueName, "concurrency", concurrency)
	}
	return nil
}

// handlers 把注册的业务 handler 包装成带执行观测的版本：执行日志与指标。
// 终态不再由此回写——worker 执行完由 queue 的完成监听器发完成事件，控制面
// 落表（completions.go）；失败终态由对账按 backend 状态收敛。断言成立由
// TaskSpec.Validate 的签名约定保证。
func handlers(ctx context.Context, reg *tasks.Registry) map[string]any {
	specs := reg.Enabled() // 禁用任务不注册 handler（worker 也不启动，见 launchWorkers）
	out := make(map[string]any, len(specs))
	for _, ts := range specs {
		raw := ts.Handler.(func(string, int64) error)
		resource := ts.Resource
		out[ts.HandlerName()] = func(payload string, taskID int64) error {
			m := telemetry.I()
			start := time.Now()
			slog.Debug("schedule: task execution started", "resource", resource, "task_id", taskID)
			err := raw(payload, taskID)
			elapsed := time.Since(start)
			result := "succeeded"
			if err != nil {
				result = "failed"
				slog.Warn("schedule: task execution failed",
					"resource", resource, "task_id", taskID,
					"duration_ms", elapsed.Milliseconds(), "error", err)
			} else {
				slog.Info("schedule: task execution succeeded",
					"resource", resource, "task_id", taskID,
					"duration_ms", elapsed.Milliseconds())
			}
			res := metric.WithAttributes(resAttr(resource), attribute.String(telemetry.LabelResult, result))
			m.TaskExecutionsTotal.Add(ctx, 1, res)
			m.TaskExecutionSeconds.Record(ctx, elapsed.Seconds(), res)
			return err
		}
	}
	return out
}

// ProviderSet 是 stateflux 的完整 wire 装配集：任务清单（NewSpecs +
// 各任务自身的 ProviderSet，分散在各任务包内）与框架组件（redis/queue/
// dispatch/publisher/scheduler/reconciler）。接入自有业务任务时，在 NewSpecs
// 中追加任务定义及其 ProviderSet 即可。
var ProviderSet = wire.NewSet(
	persistents.ProviderSet,
	NewSpecs,
	tasks.NewRegistry,
	provideRepo,
	NewQueueConfig,
	NewRedisClient,
	NewQueueServer,
	provideLedger,
	provideDispatcher,
	provideListener,
	providePublisher,
	provideCronScheduler,
	provideReconciler,
	provideCompletionProducer,
	provideCompletionHandler,
	provideCompletionConsumer,
	provideControlPlane,
	provideRoleWatcher,
	// 持久化转发通道：persistents.Forwarder 经 Publisher 接口重新发布内层
	// Signature，接口绑定到 dispatch.Dispatcher。
	wire.Bind(new(persistents.Publisher), new(*dispatch.Dispatcher)),
)

// Runtime 是 wire 装配出的调度器组件集，生命周期由 Run 编排。Redis 是共享
// 客户端（队列/账本/探活/完成事件通道共用），供运行期指标采样（队列积压
// 等）。Reconciler 归控制面（RoleWatcher 驱动启停），保留字段供诊断与测试。
type Runtime struct {
	Repo               states.TaskPersistentRepo
	Registry           *tasks.Registry
	Server             *queue.Server
	Listener           *Listener
	CronScheduler      *CronScheduler
	Reconciler         *states.Reconciler
	Redis              redis.UniversalClient
	Dispatcher         *dispatch.Dispatcher
	CompletionProducer *completion.Producer
	RoleWatcher        *RoleWatcher
}

// NewSpecs 汇总任务清单——任务注册的直接维护点：新增任务 = 在 tasks/ 下
// 新建目录（无依赖的任务直接提供 Spec()，有依赖的经各自构造器注入），并在
// 此加 import 与一行。wire 无多绑定能力，清单是显式枚举。
// 当前注册：persistents 持久化转发的消费侧（不生产任务）与 sayhello 演示
// 任务（@every 30s 问候语，非 Durable 直发）。框架特性测试任务
// （tasks/example/，源码带 integration 构建标签）仅在 -tags=integration 构建时
// 经 exampleTasks 追加，默认构建不含。
func NewSpecs(forwarder *persistents.Forwarder) []*tasks.TaskSpec {
	specs := []*tasks.TaskSpec{
		persistents.Spec(forwarder),
		sayhello.Spec(),
	}
	return append(specs, exampleTasks()...)
}

// provideRepo 从组装参数取任务表 repo。
func provideRepo(cfg Config) states.TaskPersistentRepo {
	return cfg.Repo
}

// defaultQueueResource 是 queue 框架兜底队列的资源名：本框架的发布都经
// dispatch 路由、始终带 RoutingKey，兜底队列只会被框架内部未路由的投递
// （如 queue 自带的周期接口）用到。这里不依赖任务清单也是 wire 装配的需要：
// Registry → NewSpecs → persistents.Forwarder → Dispatcher → Server → 本函数，
// 依赖 Registry 会成环。
const defaultQueueResource = "default"

// NewQueueConfig 构造 queue 配置，DefaultQueue 取本节点的兜底分节点队列。
func NewQueueConfig(nodeID string) *queue.Config {
	return &queue.Config{DefaultQueue: dispatch.QueueName(defaultQueueResource, nodeID)}
}

// NewRedisClient 构造共享 Redis 客户端（队列/账本/探活采样共用）。
func NewRedisClient(cfg Config, qcnf *queue.Config) redis.UniversalClient {
	return queue.NewGoRedisClient(qcnf, cfg.RedisAddrs, cfg.RedisDB)
}

// defaultLockRetries 是分布式锁（定时任务防重）的加锁重试次数。
const defaultLockRetries = 3

// NewQueueServer 构造执行框架：broker/backend/lock 共享同一客户端。
func NewQueueServer(qcnf *queue.Config, rdb redis.UniversalClient) (*queue.Server, error) {
	return queue.NewServer(qcnf,
		queue.NewRedisBrokerWithClient(qcnf, rdb),
		queue.NewRedisBackendWithClient(qcnf, rdb),
		queue.NewRedisLockWithClient(rdb, defaultLockRetries),
	)
}

// provideLedger 构造记账（缺省 key）。
func provideLedger(rdb redis.UniversalClient) *states.Ledger {
	return states.NewLedger(rdb, "")
}

// provideDispatcher 构造发布器：节点表经集群节点发现（Config 注入）查询。
func provideDispatcher(server *queue.Server, cfg Config) *dispatch.Dispatcher {
	return dispatch.New(server, cfg.ClusterDiscoverer)
}

// provideListener 构造事件总线（缺省缓冲）。
func provideListener() *Listener {
	return NewListener(0)
}

// providePublisher 构造发布通道（定时批次与恢复通道共用）。
func providePublisher(repo states.TaskPersistentRepo, disp *dispatch.Dispatcher, reg *tasks.Registry, ledger *states.Ledger, nodeID string) *Publisher {
	return NewPublisher(repo, disp, reg, ledger, nodeID)
}

// provideCronScheduler 构造定时调度器。
func provideCronScheduler(reg *tasks.Registry, pub *Publisher, disp *dispatch.Dispatcher, listener *Listener, nodeID string) (*CronScheduler, error) {
	return NewCronScheduler(reg, pub, disp, listener, nodeID)
}

// provideReconciler 构造对账器（backend 从 queue server 取）。
func provideReconciler(repo states.TaskPersistentRepo, server *queue.Server, ledger *states.Ledger, pub *Publisher, cfg Config) *states.Reconciler {
	return states.NewReconciler(repo, server.GetBackend(), ledger, pub, cfg.ReconcileInterval, 0)
}

// provideCompletionProducer 构造完成事件生产端（worker 完成钩子的下游，
// 执行面 → 控制面的终态快路径）。
func provideCompletionProducer(rdb redis.UniversalClient, nodeID string) *completion.Producer {
	return completion.NewProducer(rdb, nodeID)
}

// provideCompletionHandler 构造完成事件的落库处理器（控制面消费的终态写入）。
func provideCompletionHandler(repo states.TaskPersistentRepo, ledger *states.Ledger) completion.Handler {
	return newCompletionHandler(repo, ledger)
}

// provideCompletionConsumer 构造完成事件消费端（控制面成员）。
func provideCompletionConsumer(rdb redis.UniversalClient, nodeID string, h completion.Handler) *completion.Consumer {
	return completion.NewConsumer(rdb, nodeID, h, 0)
}

// provideControlPlane 构造控制面（对账循环 + 完成事件消费，整体启停）。
func provideControlPlane(reconciler *states.Reconciler, consumer *completion.Consumer) *ControlPlane {
	return NewControlPlane(reconciler, consumer)
}

// provideRoleWatcher 构造角色驱动：LocalRole 与本节点 ID 绑定后注入，控制面
// 随运行时角色启停。
func provideRoleWatcher(disp *dispatch.Dispatcher, cp *ControlPlane, nodeID string) *RoleWatcher {
	return NewRoleWatcher(func(ctx context.Context) (string, error) {
		return disp.LocalRole(ctx, nodeID)
	}, cp, 0)
}
