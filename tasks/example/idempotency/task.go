//go:build integration

// task.go 是幂等去重实例的 Durable echo 任务：记录执行即成功，资源名与行为
// 就地固化（幂等键的重复落表随场景构造）。
package idempotency

import (
	"time"

	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// 本实例的隔离坐标：独立测试库与 Redis db（各实例包互不重叠，见 README）。
const (
	DBName  = "stateflux_examples_idempotency"
	RedisDB = 8
)

// Resource 是实例资源名（= task_persistents.resource）。
const Resource = "idem_echo"

// Spec 构造可观测的 Durable echo 实例：落表行发布执行一次并成功收敛。
func Spec(rec *harness.Recorder) *tasks.TaskSpec {
	return &tasks.TaskSpec{
		Resource: Resource,
		Handler: func(payload string, taskID int64) error {
			rec.Record(payload, taskID)
			return nil
		},
		Durable:     true,
		Enabled:     true,
		Concurrency: 1,
		Timeout:     time.Minute,
	}
}
