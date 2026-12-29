//go:build integration

package schedule

import (
	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/cronbatch"
	"github.com/improvtrace/stateflux/tasks/example/cronstateless"
	"github.com/improvtrace/stateflux/tasks/example/disabled"
	"github.com/improvtrace/stateflux/tasks/example/forward"
	"github.com/improvtrace/stateflux/tasks/example/idempotency"
	"github.com/improvtrace/stateflux/tasks/example/routing"
)

// exampleTasks 返回框架特性测试任务清单（-tags=integration 构建专用；默认
// 构建的同名函数见 example_tasks.go，返回空）。每个任务针对一项调度特性、
// 相互独立、无注入依赖，直接枚举 Spec()、不经 wire ProviderSet——是 D12
// 「每个任务包自带 ProviderSet」装配惯例的显式例外。NewSpecs 签名不随构建
// 标签变化，wire_gen.go 无需重新生成。
//
//   - cronbatch：Durable 定时批次（factory 落表发布、并发消费）
//   - cronstateless：非 Durable 定时直发（固定 Payload，taskID=0）
//   - disabled：任务开关（Enabled=false，注册但不调度）
//   - idempotency：幂等键去重（重复 tick 不重复落表与执行）
//   - routing：分节点路由（hash_bucket 作为散列键随行携带）
//   - forward：持久化转发（AttributePersistent → leader 落表重发）
func exampleTasks() []*tasks.TaskSpec {
	return []*tasks.TaskSpec{
		cronbatch.Spec(),
		cronstateless.Spec(),
		disabled.Spec(),
		idempotency.Spec(),
		routing.Spec(),
		forward.Spec(),
	}
}
