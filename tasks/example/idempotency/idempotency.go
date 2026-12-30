//go:build integration

// Package idempotency 是框架特性测试任务：幂等键去重。factory 每次 tick 都
// 生成相同的几个幂等键（表行 ID 每次重新分配，幂等键不变）：首次 tick 落表
// 并执行，之后的 tick 落表时命中 task_persistents 的幂等键唯一索引，Create
// 返回已有行，既不新增行也不重复执行（DESIGN.md D11 / D13）。这是「至少一次
// 投递」下重复触发、多节点重复 tick 的兜底机制。源码带 integration 构建标签：
// 默认构建不含本包，-tags=integration 构建时经根包 exampleTasks 注册。
//
// 观测：每分钟仍有一条 "cron batch processed"（count=3），但
// "idempotency: executed" 只在首次 tick 出现 3 条；task_persistents 中本资源
// 的行数恒为 3（表行长期保留，重启后同样不重复执行）。
package idempotency

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/bwmarrin/snowflake"

	"github.com/improvtrace/stateflux/tasks"
)

// Resource 是任务资源名：全局唯一，路由 header AttributeResource，分节点
// 队列即 queue:example_idempotency/<node>。
const Resource = "example_idempotency"

// Cron 每分钟到点（五段表达式，最小粒度 1 分钟）。
const Cron = "* * * * *"

// batchSize 是每批生成的任务行数：幂等键只含批内序号，不含 tick，因此
// 每个 tick 生成的键集合完全相同。
const batchSize = 3

// node 是 factory 生成表行 ID 的雪花节点（节点号 12 在本示例内独占）。定时
// 事件只有 LEADER 处理，同一时刻只有一个节点跑 factory，各任务包之间节点号
// 互不相同即可。
var node, _ = snowflake.NewNode(12)

// Payload 是单条任务的参数：批内序号。
type Payload struct {
	Seq int `json:"seq"`
}

// Handle 执行一条任务：解码并校验参数，输出日志。taskID 非 0（Durable 任务
// 带表行）。
func Handle(payload string, taskID int64) error {
	var p Payload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		return fmt.Errorf("idempotency: decode payload: %w", err)
	}
	if p.Seq < 0 || p.Seq >= batchSize {
		return fmt.Errorf("idempotency: invalid seq %d", p.Seq)
	}
	slog.Info("idempotency: executed", "seq", p.Seq, "task_id", taskID)
	return nil
}

// factory 在 cron 到点时生成一批任务行。
type factory struct{}

// Generate 实现 tasks.Factory：生成 batchSize 行，幂等键 = 资源名:seq（跨
// tick 稳定；新分配的表行 ID 在键冲突时被丢弃，沿用已有行）。batch 是单批
// 上限，更小则截断，非正数按整批。
func (factory) Generate(_ context.Context, batch int) ([]tasks.DispatchableTask, error) {
	if batch <= 0 || batch > batchSize {
		batch = batchSize
	}
	spec := Spec() // 表行的超时/重试预算缺省值取自任务定义
	out := make([]tasks.DispatchableTask, 0, batch)
	for seq := 0; seq < batch; seq++ {
		payload, err := json.Marshal(Payload{Seq: seq})
		if err != nil {
			return nil, fmt.Errorf("idempotency: encode payload: %w", err)
		}
		row := spec.NewRow(payload)
		row.Id = node.Generate().Int64()
		row.IdempotencyKey = fmt.Sprintf("%s:%d", Resource, seq)
		out = append(out, tasks.DispatchableTask{Task: row})
	}
	return out, nil
}

// Spec 返回任务定义：Durable、每分钟一批、消费并发与批规模一致、执行内
// 重试 1 次。Enabled 显式开启（TaskSpec.Enabled 零值即禁用）。
func Spec() *tasks.TaskSpec {
	return &tasks.TaskSpec{
		Resource:     Resource,
		Enabled:      true,
		Concurrency:  batchSize,
		Handler:      Handle,
		Timeout:      30 * time.Second,
		Retries:      1,
		Durable:      true,
		Cron:         Cron,
		FactoryBatch: batchSize,
		Factory:      factory{},
	}
}
