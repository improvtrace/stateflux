package verify

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/telemetry"
)

// line 生成一行 `name{k="v",...} value`（labels 为键值交替的变长列表）。
func line(name string, value int, labels ...string) string {
	var lb strings.Builder
	for i := 0; i+1 < len(labels); i += 2 {
		if lb.Len() > 0 {
			lb.WriteByte(',')
		}
		fmt.Fprintf(&lb, `%s="%s"`, labels[i], labels[i+1])
	}
	if lb.Len() == 0 {
		return fmt.Sprintf("%s %d\n", name, value)
	}
	return fmt.Sprintf("%s{%s} %d\n", name, lb.String(), value)
}

// healthyRun 生成一次符合期望的抓取：3 个 tick 的常规任务、只执行一次的
// 幂等任务、直发任务，全局无错误、探活为 1。
func healthyRun() string {
	tick, exec := telemetry.CronTicksTotal, telemetry.TaskExecutionsTotal
	ok := fmt.Sprintf("%s", "succeeded")
	var b strings.Builder
	for _, task := range []struct {
		resource string
		ticks    int
		exec     int
	}{
		{"example_cron_batch", 3, 15},
		{"example_idempotency", 3, 3},
		{"example_cron_stateless", 3, 3},
	} {
		b.WriteString(line(tick, task.ticks, telemetry.LabelResource, task.resource))
		b.WriteString(line(exec, task.exec, telemetry.LabelResource, task.resource, telemetry.LabelResult, ok))
	}
	b.WriteString(line(telemetry.Up, 1))
	b.WriteString(line(telemetry.RedisUp, 1))
	b.WriteString(line(telemetry.PostgresUp, 1))
	b.WriteString(line(telemetry.ControlPlaneActive, 1))
	return b.String()
}

var expectations = []TaskExpectation{
	{Resource: "example_cron_batch", PerTick: 5},
	{Resource: "example_idempotency", PerTick: 3, Once: true},
	{Resource: "example_cron_stateless", PerTick: 1, NoRows: true},
	{Resource: "example_disabled", Disabled: true},
}

// byName 取以 name 开头的结果（通过项的名称带描述后缀，失败项的名称即任务名）。
func byName(results []Result, name string) Result {
	for _, r := range results {
		if strings.HasPrefix(r.Name, name) {
			return r
		}
	}
	return Result{Name: name, Detail: "(missing result)"}
}

func TestEvaluateHealthyRun(t *testing.T) {
	results := Evaluate(mustParse(t, healthyRun()), expectations, 3)
	assert.Equal(t, 0, Failed(results), "%+v", results)
	require.Len(t, results, 4+6, "每个任务一项 + 全局 6 项（无失败执行、错误计数器、三个探活与控制面）")
	assert.Contains(t, byName(results, "example_cron_batch").Name, "3 ticks")
	assert.Contains(t, byName(results, "example_idempotency").Name, "3 executions")
}

func TestEvaluateDetectsDeviations(t *testing.T) {
	tick, exec := telemetry.CronTicksTotal, telemetry.TaskExecutionsTotal
	res := func(resource string) []string { return []string{telemetry.LabelResource, resource} }

	cases := []struct {
		name   string
		mutate func(text string) string
		failed []string // 应判失败的结果名
	}{
		{"tick 数不足", func(s string) string {
			return strings.Replace(s, line(tick, 3, res("example_cron_batch")...), line(tick, 2, res("example_cron_batch")...), 1)
		}, []string{"example_cron_batch"}},
		{"执行数与 tick×批规模不符", func(s string) string {
			return strings.Replace(s, line(exec, 15, append(res("example_cron_batch"), telemetry.LabelResult, "succeeded")...),
				line(exec, 10, append(res("example_cron_batch"), telemetry.LabelResult, "succeeded")...), 1)
		}, []string{"example_cron_batch"}},
		{"幂等任务被重复执行", func(s string) string {
			return strings.Replace(s, line(exec, 3, append(res("example_idempotency"), telemetry.LabelResult, "succeeded")...),
				line(exec, 9, append(res("example_idempotency"), telemetry.LabelResult, "succeeded")...), 1)
		}, []string{"example_idempotency"}},
		{"出现失败执行", func(s string) string {
			return s + line(exec, 1, append(res("example_cron_batch"), telemetry.LabelResult, "failed")...)
		}, []string{"example_cron_batch", "no failed executions"}},
		{"禁用任务暴露了序列", func(s string) string {
			return s + line(tick, 1, res("example_disabled")...)
		}, []string{"example_disabled"}},
		{"错误类计数器非零", func(s string) string {
			return s + line(telemetry.PublishErrorsTotal, 2)
		}, []string{"error counters are zero"}},
		{"依赖探活为 0", func(s string) string {
			return strings.Replace(s, line(telemetry.RedisUp, 1), line(telemetry.RedisUp, 0), 1)
		}, []string{"redis is up"}},
		{"探活指标缺失", func(s string) string {
			return strings.Replace(s, line(telemetry.PostgresUp, 1), "", 1)
		}, []string{"postgresql is up"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			results := Evaluate(mustParse(t, tc.mutate(healthyRun())), expectations, 3)
			for _, name := range tc.failed {
				assert.False(t, byName(results, name).OK, "%s 应判失败: %+v", name, byName(results, name))
			}
			for _, r := range results {
				if r.OK {
					return
				}
				assert.NotEmpty(t, r.Detail, "失败项必须带说明")
			}
		})
	}
}

func TestTaskExpectationCounts(t *testing.T) {
	// 执行数：直发任务照常每个 tick 执行一次，表行数才是 0
	direct := TaskExpectation{PerTick: 1, NoRows: true}
	assert.Equal(t, 3, direct.Executions(3), "非 Durable：执行数照常")
	assert.Equal(t, 0, direct.Rows(3), "非 Durable：不落表")

	durable := TaskExpectation{PerTick: 5}
	assert.Equal(t, 15, durable.Executions(3), "常规任务：tick × 批规模")
	assert.Equal(t, 15, durable.Rows(3))

	once := TaskExpectation{PerTick: 3, Once: true}
	assert.Equal(t, 3, once.Executions(7), "幂等任务：恒为首批")
	assert.Equal(t, 3, once.Rows(7))

	off := TaskExpectation{Disabled: true}
	assert.Equal(t, 0, off.Executions(7), "禁用任务：不执行")
	assert.Equal(t, 0, off.Rows(7))
}
