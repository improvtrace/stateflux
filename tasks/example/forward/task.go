//go:build integration

// task.go 是持久化转发的内层 echo 任务：记录执行即成功（Retries=1），资源
// 名与行为就地固化。生产方与转发链路装配在 scenario_test.go。
package forward

import (
	"time"

	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// 本实例的隔离坐标：独立测试库与 Redis db（各实例包互不重叠，见 README）。
const (
	DBName  = "stateflux_examples_forward"
	RedisDB = 5
)

// Resource 是实例资源名（= task_persistents.resource，内层签名指向它）。
const Resource = "forward_echo"

// Spec 构造内层 Durable echo 实例：leader 落表重发后执行并成功收敛。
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
