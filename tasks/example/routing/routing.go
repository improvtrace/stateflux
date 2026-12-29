//go:build integration

// Package routing 是框架特性测试任务：分节点路由与选点依据。factory 生成的
// 每行带不同的 hash_bucket，发布时经 AttributeHashBucket 成为散列键
// （DESIGN.md D16 / D17）。只用哈希桶而不设 vpc / label 约束——约束过滤要求
// 节点表携带节点属性，mock-dm 不提供，带约束的任务会因无候选节点被拒绝
// 发布。源码带 integration 构建标签：默认构建不含本包，-tags=integration
// 构建时经根包 exampleTasks 注册。
//
// 选点的实际依据（路由日志的 reason / hash_key 可见）：认领发布时 ClaimPending
// 把认领节点写入 claimed_node，而 claimed 节点是选点的最优先偏好，所以 cron
// 生成的行总是落在认领它的节点上，哈希桶随行携带但不决定这类行的目标节点；
// 哈希选点只在既无 claimed 也无 target 偏好的签名上生效（如非 Durable 直发，
// 其散列键是 UUID）。本任务验证的是「哈希桶被原样带入路由」，而不是「批次
// 按桶分散到多个节点」。
package routing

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
// 队列即 queue:example_routing/<node>。
const Resource = "example_routing"

// Cron 每分钟到点（五段表达式，最小粒度 1 分钟）。
const Cron = "* * * * *"

// tickSize 把到点时刻截断为 tick 起点，供幂等键区分不同 tick 的批次。
const tickSize = time.Minute

// buckets 是每批生成的哈希桶：桶号 1..N（0 表示「不限」，不参与选点，故不
// 从 0 起），每桶一行。
const buckets = 8

// node 是 factory 生成表行 ID 的雪花节点（节点号 13 在本示例内独占）。定时
// 事件只有 LEADER 处理，同一时刻只有一个节点跑 factory，各任务包之间节点号
// 互不相同即可。
var node, _ = snowflake.NewNode(13)

// Payload 是单条任务的参数：哈希桶号与所属 tick。
type Payload struct {
	Bucket int   `json:"bucket"`
	Tick   int64 `json:"tick"` // tick 起点的 Unix 秒
}

// Handle 执行一条任务：解码并校验参数，输出日志。taskID 非 0（Durable 任务
// 带表行）。handler 看不到执行节点——节点由发布侧选定，运行在哪个实例上
// 就出现在哪个实例的日志里。
func Handle(payload string, taskID int64) error {
	var p Payload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		return fmt.Errorf("routing: decode payload: %w", err)
	}
	if p.Bucket < 1 || p.Bucket > buckets || p.Tick <= 0 {
		return fmt.Errorf("routing: invalid payload %+v", p)
	}
	slog.Info("routing: executed", "bucket", p.Bucket, "tick", p.Tick, "task_id", taskID)
	return nil
}

// factory 在 cron 到点时生成一批任务行。
type factory struct{}

// Generate 实现 tasks.Factory：生成 buckets 行，第 i 行的 HashBucket 为
// i+1（发布侧经路由日志的 hash_key 原样携带），幂等键 = 资源名:tick:桶号。
// batch 是单批上限，更小则截断，非正数按整批。
func (factory) Generate(_ context.Context, batch int) ([]tasks.DispatchableTask, error) {
	if batch <= 0 || batch > buckets {
		batch = buckets
	}
	spec := Spec() // 表行的超时/重试预算缺省值取自任务定义
	tick := time.Now().UTC().Truncate(tickSize).Unix()
	out := make([]tasks.DispatchableTask, 0, batch)
	for i := 0; i < batch; i++ {
		bucket := i + 1
		payload, err := json.Marshal(Payload{Bucket: bucket, Tick: tick})
		if err != nil {
			return nil, fmt.Errorf("routing: encode payload: %w", err)
		}
		row := spec.NewRow(payload)
		row.Id = node.Generate().Int64()
		row.IdempotencyKey = fmt.Sprintf("%s:%d:%d", Resource, tick, bucket)
		row.HashBucket = int16(bucket)
		out = append(out, tasks.DispatchableTask{Task: row})
	}
	return out, nil
}

// Spec 返回任务定义：Durable、每分钟一批、并发 4、执行内重试 1 次。Enabled
// 显式开启（TaskSpec.Enabled 零值即禁用）。
func Spec() *tasks.TaskSpec {
	return &tasks.TaskSpec{
		Resource:     Resource,
		Enabled:      true,
		Concurrency:  4,
		Handler:      Handle,
		Timeout:      30 * time.Second,
		Retries:      1,
		Durable:      true,
		Cron:         Cron,
		FactoryBatch: buckets,
		Factory:      factory{},
	}
}
