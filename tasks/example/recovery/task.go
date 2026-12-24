//go:build integration

// task.go 是启动恢复实例的 Durable echo 任务：记录执行即成功（Retries=1
// 容忍重派场景的一次重试预算），资源名与行为就地固化。
package recovery

import (
	"time"

	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// 本实例的隔离坐标：独立测试库与 Redis db（各实例包互不重叠，见 README）。
const (
	DBName  = "stateflux_examples_recovery"
	RedisDB = 4
)

// Resource 是实例资源名（= task_persistents.resource）。
const Resource = "recovery_echo"

// Spec 构造可观测的 Durable echo 实例：记录执行即成功。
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
		Retries:     1,
	}
}
