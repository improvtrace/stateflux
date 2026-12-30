// instruments.go 是埋点仪器集：由 catalog 批量构建的 otel 仪器句柄，组件
// 只经本文件暴露的 I() 取用，不写裸指标名。仪器名与 catalog.Name 完全一致
// （Prometheus 下划线形式），导出端不做任何名称转换——导出名即契约名，
// instruments_test.go 与 telemetry_test.go 有逐一回归。
//
// 仪器惰性地绑定全局 MeterProvider（首次 I() 时创建）：Setup 未调用时是
// no-op、零开销，库使用方不受影响；cmd/stateflux 在一切组件启动前调用
// Setup 装配 SDK。
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// 直方图桶（README §4.2）。
var (
	// DurationBuckets 耗时（秒）。
	DurationBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}
	// BatchRowsBuckets 批次行数。
	BatchRowsBuckets = []float64{1, 5, 10, 25, 50, 100}
	// CandidateNodesBuckets 候选节点数。
	CandidateNodesBuckets = []float64{0, 1, 2, 3, 5, 8, 13, 21}
)

// Instruments 是全部 64 个指标的埋点句柄，字段名与 catalog.go 的名称常量
// 一一对应。计数/耗时用 Float64（秒为单位的耗时与行数计数浮点即可），瞬时
// 值用 Int64/Float64 Gauge（otel v1.26+ 的同步 Gauge）。
type Instruments struct {
	// 定时触发（CronScheduler / Listener）。
	CronRegisteredTasks        metric.Int64Gauge
	CronTicksTotal             metric.Float64Counter
	CronEventsIgnoredTotal     metric.Float64Counter
	CronEventsEmittedTotal     metric.Float64Counter
	CronEventsDroppedTotal     metric.Float64Counter
	CronEventHandleSeconds     metric.Float64Histogram
	CronEventErrorsTotal       metric.Float64Counter
	ListenerEventsTotal        metric.Float64Counter
	ListenerHandlerPanicsTotal metric.Float64Counter

	// 发布通道（Publisher）。
	PublishBatchesTotal        metric.Float64Counter
	PublishBatchSeconds        metric.Float64Histogram
	PublishBatchRows           metric.Float64Histogram
	PublishTasksTotal          metric.Float64Counter
	PublishRowsClaimedTotal    metric.Float64Counter
	PublishRowsDispatchedTotal metric.Float64Counter
	PublishRowsRequeuedTotal   metric.Float64Counter
	PublishErrorsTotal         metric.Float64Counter

	// 发布器与节点表。
	DispatchAttemptsTotal           metric.Float64Counter
	DispatchSeconds                 metric.Float64Histogram
	DispatchErrorsTotal             metric.Float64Counter
	DispatchRoutedTotal             metric.Float64Counter
	DispatchCandidateNodes          metric.Float64Histogram
	DispatchNodeTableRefreshesTotal metric.Float64Counter
	DispatchNodeTableRefreshSeconds metric.Float64Histogram
	DispatchNodeTableNodes          metric.Int64Gauge
	DispatchNodeTableAgeSeconds     metric.Float64Gauge
	ClusterRequestsTotal            metric.Float64Counter
	ClusterRequestSeconds           metric.Float64Histogram
	ClusterConnectErrorsTotal       metric.Float64Counter

	// 对账（Reconciler）。
	ReconcileRoundsTotal         metric.Float64Counter
	ReconcileRoundSeconds        metric.Float64Histogram
	ReconcileInflightRows        metric.Int64Gauge
	ReconcileRowsTimedOutTotal   metric.Float64Counter
	ReconcileSettledTotal        metric.Float64Counter
	ReconcileErrorsTotal         metric.Float64Counter
	ReconcileBackendStateSeconds metric.Float64Histogram

	// 执行（handler / worker / queue）。
	TaskExecutionsTotal         metric.Float64Counter
	TaskExecutionSeconds        metric.Float64Histogram
	Workers                     metric.Int64Gauge
	WorkerConcurrency           metric.Int64Gauge
	WorkerErrorsTotal           metric.Float64Counter
	QueueMessagesReceivedTotal  metric.Float64Counter
	QueueMessagesProcessedTotal metric.Float64Counter
	QueueRetriesTotal           metric.Float64Counter
	QueuePanicsTotal            metric.Float64Counter
	QueuePendingMessages        metric.Int64Gauge
	QueueDelayedMessages        metric.Int64Gauge
	QueueBrokerErrorsTotal      metric.Float64Counter

	// 状态存储（task_persistents / ledger）。
	TaskRowsCreatedTotal  metric.Float64Counter
	TaskRowsClaimedTotal  metric.Float64Counter
	TaskRowsTerminalTotal metric.Float64Counter
	TaskRowsRequeuedTotal metric.Float64Counter
	DBOperationsTotal     metric.Float64Counter
	DBOperationSeconds    metric.Float64Histogram
	LedgerOperationsTotal metric.Float64Counter

	// 完成事件与控制面（completion 通道 / control plane）。
	CompletionEventsEmittedTotal metric.Float64Counter
	CompletionEventErrorsTotal   metric.Float64Counter
	CompletionEventsStaleTotal   metric.Float64Counter
	ControlPlaneActive           metric.Int64Gauge

	// 进程与依赖（runtime）。
	Up               metric.Int64Gauge
	StartTimeSeconds metric.Float64Gauge
	RuntimeInfo      metric.Int64Gauge
	PostgresUp       metric.Int64Gauge
	RedisUp          metric.Int64Gauge
}

var (
	instOnce sync.Once
	inst     *Instruments
)

// I 返回埋点仪器集：首次调用时以全局 MeterProvider 构建并缓存。telemetry
// 未装配时全局 provider 为 no-op，返回的仪器空操作（构建不报错）。
func I() *Instruments {
	instOnce.Do(func() {
		is, err := NewInstruments(otel.GetMeterProvider().Meter("github.com/improvtrace/stateflux"))
		if err != nil {
			// 仪器名与类型都来自 catalog（已由 catalog_test 校验合法），
			// 走到这里说明实现缺陷：记日志并以 no-op 兜底，不让业务失败。
			slog.Error("telemetry: failed to build instruments", "error", err)
			inst = &Instruments{}
			return
		}
		inst = is
	})
	return inst
}

// Materialize 预登记全部计数器（写 0）：Prometheus 只导出已观测的 family，
// 预登记让「无 tick」类告警从进程启动即可评估（rate(...)==0 而非无数据）。
// 直方图不预登记（0 观测会污染 _sum/_count），首次观测后自然出现；瞬时值
// gauge 由进程启动与采样路径赋值。进程启动时调用一次。
func (is *Instruments) Materialize(ctx context.Context) {
	for _, c := range []metric.Float64Counter{
		is.CronTicksTotal, is.CronEventsIgnoredTotal, is.CronEventsEmittedTotal,
		is.CronEventsDroppedTotal,
		is.CronEventErrorsTotal, is.ListenerEventsTotal, is.ListenerHandlerPanicsTotal,
		is.PublishBatchesTotal, is.PublishTasksTotal, is.PublishRowsClaimedTotal,
		is.PublishRowsDispatchedTotal, is.PublishRowsRequeuedTotal, is.PublishErrorsTotal,
		is.DispatchAttemptsTotal, is.DispatchErrorsTotal, is.DispatchRoutedTotal,
		is.DispatchNodeTableRefreshesTotal, is.ClusterRequestsTotal, is.ClusterConnectErrorsTotal,
		is.ReconcileRoundsTotal, is.ReconcileRowsTimedOutTotal, is.ReconcileSettledTotal,
		is.ReconcileErrorsTotal,
		is.TaskExecutionsTotal, is.WorkerErrorsTotal,
		is.QueueMessagesReceivedTotal, is.QueueMessagesProcessedTotal, is.QueueRetriesTotal,
		is.QueuePanicsTotal, is.QueueBrokerErrorsTotal,
		is.TaskRowsCreatedTotal, is.TaskRowsClaimedTotal, is.TaskRowsTerminalTotal,
		is.TaskRowsRequeuedTotal, is.DBOperationsTotal, is.LedgerOperationsTotal,
		is.CompletionEventsEmittedTotal, is.CompletionEventErrorsTotal,
		is.CompletionEventsStaleTotal,
	} {
		c.Add(ctx, 0)
	}
}

// NewInstruments 按 catalog 构建（或重建）仪器集：meter 由调用方给出（SDK
// 或 no-op），tests 经它用 manual reader 构建可断言的仪器集。
func NewInstruments(meter metric.Meter) (*Instruments, error) {
	b := &builder{meter: meter}
	c := func(name, desc string, labels ...string) metric.Float64Counter {
		return b.counter(name, desc, labels...)
	}
	h := func(name, desc string, buckets []float64, labels ...string) metric.Float64Histogram {
		return b.hist(name, desc, buckets, labels...)
	}
	gi := func(name, desc string, labels ...string) metric.Int64Gauge {
		return b.intGauge(name, desc, labels...)
	}
	gf := func(name, desc string, labels ...string) metric.Float64Gauge {
		return b.floatGauge(name, desc, labels...)
	}

	is := &Instruments{}

	// ---- 定时触发 ----
	is.CronRegisteredTasks = gi(CronRegisteredTasks, "Number of cron-triggered task resources registered in this process.")
	is.CronTicksTotal = c(CronTicksTotal, "Cron ticks fired on this node. Every node ticks; only the LEADER handles the resulting event.", LabelResource)
	is.CronEventsIgnoredTotal = c(CronEventsIgnoredTotal, "Cron events ignored because the local node is not the cluster leader (expected on every CANDIDATE and FOLLOWER node).", LabelResource, LabelReason)
	is.CronEventsEmittedTotal = c(CronEventsEmittedTotal, "Scheduler events accepted into the listener buffer.", LabelResource)
	is.CronEventsDroppedTotal = c(CronEventsDroppedTotal, "Scheduler events dropped because the listener buffer was full.", LabelResource)
	is.CronEventHandleSeconds = h(CronEventHandleSeconds, "Time spent handling one cron event on the leader, including batch generation and publishing.", DurationBuckets, LabelResource, LabelResult)
	is.CronEventErrorsTotal = c(CronEventErrorsTotal, "Cron event handling failures by stage (role lookup, unregistered resource, factory, dispatch).", LabelResource, LabelStage)
	is.ListenerEventsTotal = c(ListenerEventsTotal, "Events dispatched by the listener event loop.", LabelEvent)
	is.ListenerHandlerPanicsTotal = c(ListenerHandlerPanicsTotal, "Panics recovered while dispatching an event to a handler.", LabelHandler)

	// ---- 发布通道 ----
	is.PublishBatchesTotal = c(PublishBatchesTotal, "Publish batches handled by the publisher, by trigger and result.", LabelTrigger, LabelResult)
	is.PublishBatchSeconds = h(PublishBatchSeconds, "Time spent handling one publish batch.", DurationBuckets, LabelTrigger)
	is.PublishBatchRows = h(PublishBatchRows, "Number of task rows handled in one publish batch.", BatchRowsBuckets, LabelTrigger)
	is.PublishTasksTotal = c(PublishTasksTotal, "Tasks published by the publisher, by task kind and result.", LabelResource, LabelKind, LabelResult)
	is.PublishRowsClaimedTotal = c(PublishRowsClaimedTotal, "Task rows claimed from pending in publish batches.")
	is.PublishRowsDispatchedTotal = c(PublishRowsDispatchedTotal, "Task rows successfully published to the task queue.", LabelResource)
	is.PublishRowsRequeuedTotal = c(PublishRowsRequeuedTotal, "Task rows returned to pending after a publish failure, by reason.", LabelResource, LabelReason)
	is.PublishErrorsTotal = c(PublishErrorsTotal, "Publisher failures by processing stage.", LabelStage)

	// ---- 发布器与节点表 ----
	is.DispatchAttemptsTotal = c(DispatchAttemptsTotal, "Signatures handed to the dispatcher.", LabelResource)
	is.DispatchSeconds = h(DispatchSeconds, "Time spent routing and publishing one signature.", DurationBuckets, LabelResource, LabelResult)
	is.DispatchErrorsTotal = c(DispatchErrorsTotal, "Dispatch failures by reason.", LabelResource, LabelReason)
	is.DispatchRoutedTotal = c(DispatchRoutedTotal, "Signatures routed to a node queue, by target node.", LabelResource, LabelNode)
	is.DispatchCandidateNodes = h(DispatchCandidateNodes, "Number of online nodes that satisfied the routing constraints.", CandidateNodesBuckets, LabelResource)
	is.DispatchNodeTableRefreshesTotal = c(DispatchNodeTableRefreshesTotal, "Node table refreshes triggered by cache expiry, by result.", LabelResult)
	is.DispatchNodeTableRefreshSeconds = h(DispatchNodeTableRefreshSeconds, "Time spent fetching the cluster node table from the dm service.", DurationBuckets)
	is.DispatchNodeTableNodes = gi(DispatchNodeTableNodes, "Nodes in the last fetched node table, by online state.", LabelState)
	is.DispatchNodeTableAgeSeconds = gf(DispatchNodeTableAgeSeconds, "Age of the node table cache at the last routing decision.")
	is.ClusterRequestsTotal = c(ClusterRequestsTotal, "Requests sent to the cluster discovery service, by method and result.", LabelMethod, LabelResult)
	is.ClusterRequestSeconds = h(ClusterRequestSeconds, "Time spent per cluster discovery request.", DurationBuckets, LabelMethod)
	is.ClusterConnectErrorsTotal = c(ClusterConnectErrorsTotal, "Failed connections to the cluster discovery service.")

	// ---- 对账 ----
	is.ReconcileRoundsTotal = c(ReconcileRoundsTotal, "Reconciliation rounds completed, by trigger and result.", LabelTrigger, LabelResult)
	is.ReconcileRoundSeconds = h(ReconcileRoundSeconds, "Time spent in one reconciliation round.", DurationBuckets, LabelTrigger)
	is.ReconcileInflightRows = gi(ReconcileInflightRows, "Inflight rows returned by the last reconciliation scan, capped by the batch size.")
	is.ReconcileRowsTimedOutTotal = c(ReconcileRowsTimedOutTotal, "Inflight rows that exceeded their execution budget and were settled.", LabelResource)
	is.ReconcileSettledTotal = c(ReconcileSettledTotal, "Rows settled by reconciliation, by outcome.", LabelResource, LabelOutcome)
	is.ReconcileErrorsTotal = c(ReconcileErrorsTotal, "Reconciliation failures by stage.", LabelStage)
	is.ReconcileBackendStateSeconds = h(ReconcileBackendStateSeconds, "Time spent querying the queue backend for a task terminal state.", DurationBuckets)

	// ---- 执行 ----
	is.TaskExecutionsTotal = c(TaskExecutionsTotal, "Handler executions, by resource and result.", LabelResource, LabelResult)
	is.TaskExecutionSeconds = h(TaskExecutionSeconds, "Handler execution duration, by resource and result.", DurationBuckets, LabelResource, LabelResult)
	is.Workers = gi(Workers, "Workers launched by this process, one per resource and node.", LabelResource, LabelNode)
	is.WorkerConcurrency = gi(WorkerConcurrency, "Configured consumer concurrency per resource.", LabelResource)
	is.WorkerErrorsTotal = c(WorkerErrorsTotal, "Workers that exited with an error.", LabelResource)
	is.QueueMessagesReceivedTotal = c(QueueMessagesReceivedTotal, "Messages delivered to a worker queue.", LabelQueue)
	is.QueueMessagesProcessedTotal = c(QueueMessagesProcessedTotal, "Messages processed by a worker, by result.", LabelQueue, LabelResult)
	is.QueueRetriesTotal = c(QueueRetriesTotal, "Task executions retried by the queue framework.", LabelQueue)
	is.QueuePanicsTotal = c(QueuePanicsTotal, "Task panics recovered by the queue framework.", LabelQueue)
	is.QueuePendingMessages = gi(QueuePendingMessages, "Messages waiting in a Redis queue, sampled on scrape or on a fixed interval.", LabelQueue)
	is.QueueDelayedMessages = gi(QueueDelayedMessages, "Messages scheduled in the delayed set, sampled on scrape or on a fixed interval.", LabelQueue)
	is.QueueBrokerErrorsTotal = c(QueueBrokerErrorsTotal, "Redis broker operation failures by operation.", LabelOperation)

	// ---- 状态存储 ----
	is.TaskRowsCreatedTotal = c(TaskRowsCreatedTotal, "Task rows created by the publisher, by result.", LabelResource, LabelResult)
	is.TaskRowsClaimedTotal = c(TaskRowsClaimedTotal, "Task rows claimed from pending.", LabelResource)
	is.TaskRowsTerminalTotal = c(TaskRowsTerminalTotal, "Task rows written to a terminal outcome.", LabelResource, LabelOutcome)
	is.TaskRowsRequeuedTotal = c(TaskRowsRequeuedTotal, "Task rows returned to pending for redispatch, by reason.", LabelResource, LabelReason)
	is.DBOperationsTotal = c(DBOperationsTotal, "task_persistents database operations, by operation and result.", LabelOperation, LabelResult)
	is.DBOperationSeconds = h(DBOperationSeconds, "task_persistents database operation latency.", DurationBuckets, LabelOperation)
	is.LedgerOperationsTotal = c(LedgerOperationsTotal, "Redis ledger operations, by operation and result.", LabelOperation, LabelResult)

	// ---- 完成事件与控制面 ----
	is.CompletionEventsEmittedTotal = c(CompletionEventsEmittedTotal, "Completion events emitted to the completion stream, by outcome.", LabelOutcome)
	is.CompletionEventErrorsTotal = c(CompletionEventErrorsTotal, "Completion channel failures by stage (encode, emit, decode, handle, ack).", LabelStage)
	is.CompletionEventsStaleTotal = c(CompletionEventsStaleTotal, "Completion events rejected because they no longer match the row's current execution.", LabelResource)
	is.ControlPlaneActive = gi(ControlPlaneActive, "1 while this process runs the control plane (reconciliation and completion consumption), 0 otherwise.")

	// ---- 进程与依赖 ----
	is.Up = gi(Up, "1 when the stateflux process is running.")
	is.StartTimeSeconds = gf(StartTimeSeconds, "Unix timestamp of process start.")
	is.RuntimeInfo = gi(RuntimeInfo, "Static identity of this process; the value is always 1.", LabelNode)
	is.PostgresUp = gi(PostgresUp, "1 when the PostgreSQL connection passes a health probe, 0 otherwise.")
	is.RedisUp = gi(RedisUp, "1 when the Redis connection passes a health probe, 0 otherwise.")

	if b.err != nil {
		return nil, b.err
	}
	return is, nil
}

// builder 逐个构建仪器并收集首个错误（调用方一次性上报）。
type builder struct {
	meter metric.Meter
	err   error
}

func (b *builder) fail(name string, err error) {
	if b.err == nil {
		b.err = fmt.Errorf("telemetry: build %s: %w", name, err)
	}
}

func (b *builder) counter(name, desc string, labels ...string) metric.Float64Counter {
	is, err := b.meter.Float64Counter(name, metric.WithDescription(desc), metric.WithUnit("1"))
	if err != nil {
		b.fail(name, err)
	}
	return is
}

func (b *builder) hist(name, desc string, buckets []float64, labels ...string) metric.Float64Histogram {
	is, err := b.meter.Float64Histogram(name,
		metric.WithDescription(desc),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(buckets...),
	)
	if err != nil {
		b.fail(name, err)
	}
	return is
}

func (b *builder) intGauge(name, desc string, labels ...string) metric.Int64Gauge {
	is, err := b.meter.Int64Gauge(name, metric.WithDescription(desc))
	if err != nil {
		b.fail(name, err)
	}
	return is
}

func (b *builder) floatGauge(name, desc string, labels ...string) metric.Float64Gauge {
	is, err := b.meter.Float64Gauge(name, metric.WithDescription(desc))
	if err != nil {
		b.fail(name, err)
	}
	return is
}
