//go:build integration

// Package forward 是框架特性测试任务：持久化转发。factory 不落表，而是产出
// 带 AttributePersistent 标记的 Signature（表行 ID 由生产方分配）；Publisher
// 把它交给 dispatcher 后被包装成 persistent_forward、仅投给 leader，leader
// 侧的 tasks/persistents 落 task_persistents、认领、重发内层 Signature，最终
// 由本任务的 handler 执行并回写终态（DESIGN.md D18）。由此走通「任何节点只经
// Dispatcher 即可提交持久化任务、DB 写入收敛在 leader」的完整链路。源码带
// integration 构建标签：默认构建不含本包，-tags=integration 构建时经根包
// exampleTasks 注册。
//
// 观测：每分钟一条 "cron batch processed"（count=1）与一条
// "forward: executed"（task_id 非 0）；task_persistents 中本资源的行由
// persistents 写入，幂等键为 task_{id}；--log-level debug 可见
// "forwarding persistent signature" 与 "signature persisted and republished"。
package forward

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/bwmarrin/snowflake"

	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
)

const (
	// Resource 是任务资源名：全局唯一。既是内层 Signature 的路由资源
	// （AttributeResource，队列为 queue:example_forward/<node>），也是它的
	// handler 注册名。
	Resource = "example_forward"

	// Cron 每分钟到点（五段表达式，最小粒度 1 分钟）。
	Cron = "* * * * *"

	// retries 是内层 Signature 的执行内重试次数（Signature.RetryCount）。
	retries = 1
)

// node 是分配表行 ID 的雪花节点（节点号 16 在本示例内独占）。转发协议要求
// ID 由生产方分配（leader 侧不再发号），所以每个生产节点须持有不同节点号。
var node, _ = snowflake.NewNode(16)

// Payload 是内层 Signature 承载的参数：提交时刻的 Unix 秒。
type Payload struct {
	SubmittedAt int64 `json:"submitted_at"`
}

// Handle 执行转发落表后的内层任务：解码参数并输出日志。taskID 非 0——值是
// factory 分配、经转发落表的那个表行 ID。
func Handle(payload string, taskID int64) error {
	var p Payload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		return fmt.Errorf("forward: decode payload: %w", err)
	}
	slog.Info("forward: executed", "submitted_at", p.SubmittedAt, "task_id", taskID)
	return nil
}

// factory 在 cron 到点时产出一条待持久化的 Signature。
type factory struct{}

// Generate 实现 tasks.Factory：每次固定一条，batch 上限不适用。产物的
// Task 为空、Sig 非空——Publisher 按「无状态直发」交给 dispatcher，而
// Sig 带 AttributePersistent 标记，dispatcher 不直接投递而是转发给 leader。
// 内层 Signature 遵循发布约定：UUID 为表行协议 task_{id}（落表后即幂等
// 键），Args 固定两参（payload JSON + 生产方分配的 taskID）。
func (factory) Generate(_ context.Context, _ int) ([]tasks.DispatchableTask, error) {
	id := node.Generate().Int64()
	payload, err := json.Marshal(Payload{SubmittedAt: time.Now().Unix()})
	if err != nil {
		return nil, fmt.Errorf("forward: encode payload: %w", err)
	}
	sig := &queue.Signature{
		UUID: states.SignatureUUID(id),
		Name: Resource,
		Args: []queue.Arg{
			{Type: "string", Value: string(payload)},
			{Type: "int64", Value: id},
		},
		Headers: queue.Headers{
			dispatch.AttributeResource:   Resource,
			dispatch.AttributePersistent: "true", // 存在即触发转发，值不参与判断
		},
		RetryCount: retries,
	}
	return []tasks.DispatchableTask{{Sig: sig}}, nil
}

// Spec 返回任务定义：Durable 仅为满足「带 factory 的定时任务必须是
// Durable」的校验——本任务自己不落表，落表发生在 leader 侧的 persistents。
// 单并发足够。Enabled 显式开启（TaskSpec.Enabled 零值即禁用）。
func Spec() *tasks.TaskSpec {
	return &tasks.TaskSpec{
		Resource:     Resource,
		Enabled:      true,
		Concurrency:  1,
		Handler:      Handle,
		Timeout:      30 * time.Second,
		Retries:      retries,
		Durable:      true,
		Cron:         Cron,
		FactoryBatch: 1,
		Factory:      factory{},
	}
}
