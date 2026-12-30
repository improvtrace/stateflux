package verify

import (
	"fmt"
	"strings"

	"github.com/improvtrace/stateflux/telemetry"
)

// TaskExpectation 描述一个定时资源在运行态应有的表现。期望以数据传入，
// 本包不 import 任务包。
type TaskExpectation struct {
	Resource string // 任务资源名
	PerTick  int    // 每个 cron tick 应执行的次数（Durable 任务同时落表）
	Once     bool   // 幂等任务：只在首个 tick 执行 PerTick 次，之后的 tick 不再执行
	Disabled bool   // 禁用任务：不得出现任何带该资源的序列
	NoRows   bool   // 非 Durable 任务：执行数照常，但不落表
}

// Executions 返回该任务在给定 tick 数下应执行的次数：幂等任务只在首个 tick
// 执行，其余任务每个 tick 执行 PerTick 次。
func (e TaskExpectation) Executions(ticks float64) int {
	switch {
	case e.Disabled:
		return 0
	case e.Once:
		return e.PerTick
	default:
		return int(ticks) * e.PerTick
	}
}

// Rows 返回该任务在给定 tick 数下应落的表行数：非 Durable 任务（NoRows）照常
// 执行但不落表，禁用任务既不执行也不落表。
func (e TaskExpectation) Rows(ticks float64) int {
	if e.NoRows {
		return 0
	}
	return e.Executions(ticks)
}

// Result 是一项检查的结果；OK 为 false 时 Detail 说明偏差。
type Result struct {
	Name   string
	Detail string
	OK     bool
}

func pass(name string) Result { return Result{Name: name, OK: true} }

func fail(name, format string, args ...any) Result {
	return Result{Name: name, OK: false, Detail: fmt.Sprintf(format, args...)}
}

// Failed 统计失败项数量。
func Failed(results []Result) int {
	n := 0
	for _, r := range results {
		if !r.OK {
			n++
		}
	}
	return n
}

// errorMetrics 是运行态任何非零取值都算异常的错误类计数器。
var errorMetrics = []string{
	telemetry.CronEventErrorsTotal,
	telemetry.CronEventsDroppedTotal,
	telemetry.ListenerHandlerPanicsTotal,
	telemetry.PublishErrorsTotal,
	telemetry.DispatchErrorsTotal,
	telemetry.ReconcileErrorsTotal,
	telemetry.ReconcileRowsTimedOutTotal,
	telemetry.CompletionEventErrorsTotal,
	telemetry.WorkerErrorsTotal,
}

// upGauges 是应为 1 的探活 gauge：进程自身、两个依赖与控制面（单节点运行
// 即 node-1 = LEADER，控制面必须在本进程活跃）。
var upGauges = []struct{ name, metric string }{
	{"process", telemetry.Up},
	{"redis", telemetry.RedisUp},
	{"postgresql", telemetry.PostgresUp},
	{"control plane", telemetry.ControlPlaneActive},
}

// Evaluate 按期望表检查一次抓取：每个任务一项结果（tick 数与执行数，含
// 幂等任务的「之后不再执行」与禁用任务的「无任何序列」），随后是与具体
// 任务无关的全局检查。minTicks 是要求的最少 tick 数——幂等语义至少需要
// 两个 tick 才有意义。
func Evaluate(m *Metrics, expectations []TaskExpectation, minTicks int) []Result {
	results := make([]Result, 0, len(expectations)+len(upGauges)+2)
	for _, e := range expectations {
		results = append(results, evaluateTask(m, e, minTicks))
	}
	return append(results, globalChecks(m)...)
}

func evaluateTask(m *Metrics, e TaskExpectation, minTicks int) Result {
	if e.Disabled {
		if m.HasLabel(telemetry.LabelResource, e.Resource) {
			return fail(e.Resource, "disabled task must not expose any series")
		}
		return pass(e.Resource + " (disabled: no series)")
	}
	ticks := m.Sum(telemetry.CronTicksTotal, map[string]string{telemetry.LabelResource: e.Resource})
	if ticks < float64(minTicks) {
		return fail(e.Resource, "ticks %.0f < %d", ticks, minTicks)
	}
	succeeded := m.Sum(telemetry.TaskExecutionsTotal, map[string]string{
		telemetry.LabelResource: e.Resource, telemetry.LabelResult: "succeeded"})
	failed := m.Sum(telemetry.TaskExecutionsTotal, map[string]string{
		telemetry.LabelResource: e.Resource, telemetry.LabelResult: "failed"})
	want := float64(e.Executions(ticks))
	if succeeded != want || failed > 0 {
		return fail(e.Resource, "over %.0f ticks: %.0f succeeded + %.0f failed executions, want %.0f%s",
			ticks, succeeded, failed, want, e.rule())
	}
	return pass(fmt.Sprintf("%s (%.0f ticks, %.0f executions)", e.Resource, ticks, succeeded))
}

// rule 描述期望的来源，用于失败信息。
func (e TaskExpectation) rule() string {
	if e.Once {
		return fmt.Sprintf(" (idempotent: executed once, %d tasks)", e.PerTick)
	}
	return fmt.Sprintf(" (%d per tick)", e.PerTick)
}

// globalChecks 是与具体任务无关的检查：无失败执行、错误类计数器为 0、进程
// 与依赖的探活为 1。
func globalChecks(m *Metrics) []Result {
	results := make([]Result, 0, len(upGauges)+2)
	if failed := m.Sum(telemetry.TaskExecutionsTotal, map[string]string{telemetry.LabelResult: "failed"}); failed > 0 {
		results = append(results, fail("no failed executions", "%.0f failed executions across all tasks", failed))
	} else {
		results = append(results, pass("no failed executions"))
	}

	var offenders []string
	for _, name := range errorMetrics {
		if v := m.Sum(name, nil); v > 0 {
			offenders = append(offenders, fmt.Sprintf("%s=%.0f", strings.TrimPrefix(name, telemetry.Namespace+"_"), v))
		}
	}
	if len(offenders) > 0 {
		results = append(results, fail("error counters are zero", "%s", strings.Join(offenders, ", ")))
	} else {
		results = append(results, pass("error counters are zero"))
	}

	for _, g := range upGauges {
		if v := m.Sum(g.metric, nil); v != 1 {
			results = append(results, fail(g.name+" is up", "%s = %.0f, want 1", g.metric, v))
		} else {
			results = append(results, pass(g.name+" is up"))
		}
	}
	return results
}
