//go:build integration

// Package disabled 是框架特性测试任务：任务开关。与 cronstateless 同形但
// Enabled=false——仍注册进 Registry（可 Get/Specs 查询、参与合法性校验），
// 但不注册 cron、不启动 worker，恢复通道也跳过它的 pending 行
// （DESIGN.md D19）。覆盖 TaskSpec.Enabled 零值即禁用的约定。源码带
// integration 构建标签：默认构建不含本包，-tags=integration 构建时经根包
// exampleTasks 注册。
//
// 观测：启动日志的 resources / timed_resources 计数与 "cron task registered"
// 列表都不含本资源，也永远不会出现 "disabled: executed"；改成 Enabled: true
// 后重启即被调度。
package disabled

import (
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/improvtrace/stateflux/tasks"
)

// Resource 是任务资源名：全局唯一。启用时分节点队列为
// queue:example_disabled/<node>。
const Resource = "example_disabled"

// Cron 是启用后的触发周期（当前不生效：Enabled=false 不注册 cron 条目）。
const Cron = "@every 30s"

// defaultPayload 是启用后到点直发的固定参数，字段须与 Payload 一致。
const defaultPayload = `{"n":9}`

// Payload 是直发参数。
type Payload struct {
	N int `json:"n"`
}

// Handle 执行一条任务：解码参数并输出日志。按当前定义不会被调用——出现
// 本日志即说明 Enabled=false 未生效。
func Handle(payload string, taskID int64) error {
	var p Payload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		return fmt.Errorf("disabled: decode payload: %w", err)
	}
	slog.Info("disabled: executed", "n", p.N, "task_id", taskID)
	return nil
}

// Spec 返回任务定义：与 cronstateless 同构（非 Durable、固定 Payload、
// @every 30s），仅 Enabled=false。
func Spec() *tasks.TaskSpec {
	return &tasks.TaskSpec{
		Resource:    Resource,
		Enabled:     false,
		Concurrency: 1,
		Handler:     Handle,
		Payload:     json.RawMessage(defaultPayload),
		Cron:        Cron,
	}
}
