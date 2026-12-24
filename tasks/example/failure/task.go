//go:build integration

// task.go 是恒败的 Durable 任务实例：资源名与行为就地固化（记录执行、恒
// 返回错误、Retries=1），供 scenario_test.go 驱动失败收敛语义。
package failure

import (
	"fmt"
	"time"

	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// 本实例的隔离坐标：独立测试库与 Redis db（各实例包互不重叠，见 README）。
const (
	DBName  = "stateflux_examples_failure"
	RedisDB = 3
)

// Resource 是实例资源名（= task_persistents.resource）。
const Resource = "failure_always_fail"

// Spec 构造恒败的 Durable 实例：执行内重试（Retries=1）耗尽仍失败，行保持
// dispatched（失败不内联回写），终态由对账按 backend FAILURE 收敛。
func Spec(rec *harness.Recorder) *tasks.TaskSpec {
	return &tasks.TaskSpec{
		Resource: Resource,
		Handler: func(payload string, taskID int64) error {
			rec.Record(payload, taskID)
			return fmt.Errorf("failure: injected failure (task %d)", taskID)
		},
		Durable:     true,
		Enabled:     true,
		Concurrency: 1,
		Timeout:     time.Minute,
		Retries:     1,
	}
}
