//go:build integration

// task.go 是定时触发的任务实例组：三个具体实例（定时 Durable、定时直发、
// 禁用）就地固化资源名与行为，供 scenario_test.go 组合驱动定时调度语义。
package timer

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/bwmarrin/snowflake"

	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// 本实例的隔离坐标：独立测试库与 Redis db（各实例包互不重叠，见 README）。
const (
	DBName  = "stateflux_examples_timer"
	RedisDB = 2
)

// 实例资源名（= task_persistents.resource，直发实例不过表仅作注册名）。
const (
	DurableResource  = "timer_durable"  // 定时 Durable：tick 经 Factory 落表发布
	PeriodicResource = "timer_periodic" // 定时直发：不过表，taskID 恒 0
	DisabledResource = "timer_disabled" // 禁用：Enabled=false，零执行
)

// durableNode 是 Durable 实例 Factory 的雪花节点（独占节点号，见 README 分配表）。
var durableNode, _ = snowflake.NewNode(4)

// Durable 构造定时 Durable 实例：@every 1s 到点经 Factory 生成 5 行落表并
// 立即发布；幂等键跨 tick 稳定（<resource>:<序号>），重复 tick 由幂等键去
// 重；Retries=1 执行内重试。
func Durable(rec *harness.Recorder) *tasks.TaskSpec {
	handle := echo(rec)
	return &tasks.TaskSpec{
		Resource:     DurableResource,
		Handler:      handle,
		Durable:      true,
		Cron:         "@every 1s",
		FactoryBatch: 5,
		Factory:      &cronFactory{res: DurableResource, node: durableNode, handler: handle},
		Enabled:      true,
		Concurrency:  1,
		Timeout:      time.Minute,
		Retries:      1,
	}
}

// Periodic 构造定时直发实例（非 Durable）：@every 1s 到点自组 Signature
// 直发不过表（taskID 恒 0），固定 Payload {"n":7}。
func Periodic(rec *harness.Recorder) *tasks.TaskSpec {
	return stateless(PeriodicResource, rec, json.RawMessage(`{"n":7}`))
}

// Disabled 与 Periodic 同构但禁用（Enabled=false）：不注册 cron 条目、不启
// 动 worker，恢复通道冻结其 pending 行；场景窗口内应零执行、零落表。
func Disabled(rec *harness.Recorder) *tasks.TaskSpec {
	ts := stateless(DisabledResource, rec, json.RawMessage(`{"n":9}`))
	ts.Enabled = false
	return ts
}

// stateless 是直发实例的公共装配（包内共享，不跨实例包）。
func stateless(res string, rec *harness.Recorder, payload json.RawMessage) *tasks.TaskSpec {
	return &tasks.TaskSpec{
		Resource:    res,
		Handler:     echo(rec),
		Cron:        "@every 1s",
		Payload:     payload,
		Enabled:     true,
		Concurrency: 1,
		Timeout:     time.Minute,
	}
}

// echo 返回记录执行的 handler（成功即返回 nil）。
func echo(rec *harness.Recorder) func(string, int64) error {
	return func(payload string, taskID int64) error {
		rec.Record(payload, taskID)
		return nil
	}
}

// cronFactory 是 Durable 实例的 Factory：每次 Generate 生成 batch 行。
type cronFactory struct {
	res     string
	node    *snowflake.Node
	handler func(string, int64) error
}

// Generate 实现 tasks.Factory。
func (f *cronFactory) Generate(ctx context.Context, batch int) ([]tasks.DispatchableTask, error) {
	out := make([]tasks.DispatchableTask, 0, batch)
	spec := &tasks.TaskSpec{Resource: f.res, Handler: f.handler, Durable: true}
	for i := 0; i < batch; i++ {
		payload, err := json.Marshal(map[string]int{"n": i})
		if err != nil {
			return nil, err
		}
		row := spec.NewRow(payload)
		row.Id = f.node.Generate().Int64()
		row.IdempotencyKey = fmt.Sprintf("%s:%d", f.res, i)
		out = append(out, tasks.DispatchableTask{Task: row})
	}
	return out, nil
}
