//go:build integration

// scenario_test.go 定时触发用例：直发不过表、Factory 落表发布与幂等去重、
// 禁用任务零执行。
package timer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// TestTimer 定时触发：非 Durable 定时任务直发不过表（taskID 恒 0）；
// Durable 任务经 CronEvent 走 factory 落表并立即发布，重复 tick 由幂等键去
// 重；禁用任务（Enabled=false）不注册 cron 条目，场景窗口内零执行。亚分钟
// 节奏用 @every 描述符表达，与五段 cron 走同一 CronScheduler 代码路径。
func TestTimer(t *testing.T) {
	h := harness.Setup(t, DBName, RedisDB)
	h.Reset(t)

	durable := harness.NewRecorder()
	periodic := harness.NewRecorder()
	disabled := harness.NewRecorder()
	rt := h.StartRuntime(t, []*tasks.TaskSpec{
		Durable(durable),
		Periodic(periodic),
		Disabled(disabled),
	})
	defer rt.Stop()

	// 非 Durable：两个周期内至少两次直发，payload 为 TaskSpec 固定参数
	harness.WaitFor(t, "定时直发至少两次", harness.WaitDefault, func() bool {
		return len(periodic.Calls()) >= 2
	})
	for _, c := range periodic.Calls()[:2] {
		assert.Zero(t, c.TaskID, "直发无表行，taskID 恒 0")
		assert.JSONEq(t, `{"n":7}`, c.Payload)
	}

	// Durable：tick 经 factory 落表、发布并执行
	harness.WaitFor(t, "定时批次 5 行全部执行", harness.WaitDefault, func() bool {
		return len(durable.Calls()) == 5
	})
	assert.Equal(t, 5, h.CountRows(t, DurableResource))
	// 跨多个 tick（@every 1s）：同键重复生成被去重，不再产生新执行
	time.Sleep(2500 * time.Millisecond)
	assert.Equal(t, 5, h.CountRows(t, DurableResource), "重复 tick 不应新增行")
	assert.Len(t, durable.Calls(), 5, "重复 tick 不应重复执行")

	// 禁用任务：至此场景已跨 ≥ 3 个触发周期，零执行、零落表
	assert.Empty(t, disabled.Calls(), "Enabled=false 的任务不应被调度执行")
	assert.Zero(t, h.CountRows(t, DisabledResource), "禁用任务不应有落表行")
}
