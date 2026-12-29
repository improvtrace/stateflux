//go:build integration

// Package cronstateless 是框架特性测试任务：非 Durable 定时直发。cron 到点
// 以固定 Payload 自组 Signature 经 dispatcher 直发，不落 task_persistents、
// 不进对账，丢了由下个周期自然覆盖；handler 收到的 taskID 恒为 0
// （DESIGN.md D2）。覆盖 TaskSpec 的 Durable=false / Payload / Cron。源码带
// integration 构建标签：默认构建不含本包，-tags=integration 构建时经根包
// exampleTasks 注册。
//
// 观测：每 30 秒一条 "stateless task dispatched" 与一条
// "cronstateless: executed"（task_id=0）；task_persistents 中没有本资源的行。
package cronstateless

import (
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/improvtrace/stateflux/tasks"
)

// Resource 是任务资源名：全局唯一，路由 header AttributeResource，分节点
// 队列即 queue:example_cron_stateless/<node>。
const Resource = "example_cron_stateless"

// Cron 每 30 秒触发一次：亚分钟节奏用 robfig/cron 的 @every 描述符表达
// （五段表达式最小粒度为 1 分钟）。
const Cron = "@every 30s"

// defaultPayload 是到点直发的固定参数，字段须与 Payload 一致。
const defaultPayload = `{"n":7}`

// Payload 是直发参数。
type Payload struct {
	N int `json:"n"`
}

// Handle 执行一条任务：解码参数并输出日志。taskID 恒为 0——非 Durable 直发
// 没有表行。
func Handle(payload string, taskID int64) error {
	var p Payload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		return fmt.Errorf("cronstateless: decode payload: %w", err)
	}
	slog.Info("cronstateless: executed", "n", p.N, "task_id", taskID)
	return nil
}

// Spec 返回任务定义：非 Durable、无 factory、单并发，Payload 是到点直发的
// 固定参数。Enabled 显式开启（TaskSpec.Enabled 零值即禁用）。
func Spec() *tasks.TaskSpec {
	return &tasks.TaskSpec{
		Resource:    Resource,
		Enabled:     true,
		Concurrency: 1,
		Handler:     Handle,
		Payload:     json.RawMessage(defaultPayload),
		Cron:        Cron,
	}
}
