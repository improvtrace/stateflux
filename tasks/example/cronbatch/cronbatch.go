//go:build integration

// Package cronbatch 是框架特性测试任务：Durable 定时批次。cron 到点由
// factory 生成一批任务行（每 tick 一批、批内每行一条），落 task_persistents
// 后立即发布，worker 按 Concurrency 并发消费，成功后由框架回写终态
// （DESIGN.md D13）。覆盖 TaskSpec 的 Durable / Cron / Factory / FactoryBatch /
// Concurrency / Retries。源码带 integration 构建标签：默认构建不含本包，
// -tags=integration 构建时经根包 exampleTasks 注册。
//
// 观测：每分钟一条 "cron batch processed"（count=5）与 5 条
// "cronbatch: executed"；task_persistents 中本资源的行每分钟新增 5 条，终态
// 均为 succeeded。
package cronbatch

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
// 队列即 queue:example_cron_batch/<node>。
const Resource = "example_cron_batch"

// Cron 每分钟到点（五段表达式，最小粒度 1 分钟）。
const Cron = "* * * * *"

// batchSize 是每批生成的任务行数，也是消费并发（每行一个执行槽）。
const batchSize = 5

// tickSize 把到点时刻截断为 tick 起点：同一分钟内的重复 tick（如切主瞬间
// 新旧主各触发一拍）生成相同的幂等键，落表时命中已有行而不重复执行。
const tickSize = time.Minute

// node 是 factory 生成表行 ID 的雪花节点（节点号 11 在本示例内独占）。定时
// 事件只有 LEADER 处理，同一时刻只有一个节点跑 factory，各任务包之间节点号
// 互不相同即可。
var node, _ = snowflake.NewNode(11)

// Payload 是单条任务的参数：批内序号与所属 tick。
type Payload struct {
	Seq  int   `json:"seq"`
	Tick int64 `json:"tick"` // tick 起点的 Unix 秒
}

// Handle 执行一条任务：解码并校验参数，输出日志。taskID 非 0（Durable 任务
// 带表行）。
func Handle(payload string, taskID int64) error {
	var p Payload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		return fmt.Errorf("cronbatch: decode payload: %w", err)
	}
	if p.Seq < 0 || p.Seq >= batchSize || p.Tick <= 0 {
		return fmt.Errorf("cronbatch: invalid payload %+v", p)
	}
	slog.Info("cronbatch: executed", "seq", p.Seq, "tick", p.Tick, "task_id", taskID)
	return nil
}

// factory 在 cron 到点时生成一批任务行。
type factory struct{}

// Generate 实现 tasks.Factory：生成 batchSize 行，幂等键 = 资源名:tick:seq。
// batch 是单批上限，更小则截断，非正数按整批。
func (factory) Generate(_ context.Context, batch int) ([]tasks.DispatchableTask, error) {
	if batch <= 0 || batch > batchSize {
		batch = batchSize
	}
	spec := Spec() // 表行的超时/重试预算缺省值取自任务定义
	tick := time.Now().UTC().Truncate(tickSize).Unix()
	out := make([]tasks.DispatchableTask, 0, batch)
	for seq := 0; seq < batch; seq++ {
		payload, err := json.Marshal(Payload{Seq: seq, Tick: tick})
		if err != nil {
			return nil, fmt.Errorf("cronbatch: encode payload: %w", err)
		}
		row := spec.NewRow(payload)
		row.Id = node.Generate().Int64()
		row.IdempotencyKey = fmt.Sprintf("%s:%d:%d", Resource, tick, seq)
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
