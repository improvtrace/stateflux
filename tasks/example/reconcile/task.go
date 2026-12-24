//go:build integration

// task.go 是对账收敛实例的 Durable echo 任务：记录执行即成功，资源名与行为
// 就地固化（backend 状态预置随场景构造）。
package reconcile

import (
	"time"

	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// 本实例的隔离坐标：独立测试库与 Redis db（各实例包互不重叠，见 README）。
const (
	DBName  = "stateflux_examples_reconcile"
	RedisDB = 6
)

// Resource 是实例资源名（= task_persistents.resource）。
const Resource = "matrix_echo"

// Spec 构造可观测的 Durable echo 实例：重派路径真实执行一次并成功收敛。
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
