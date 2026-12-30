// Package completion 是执行面 → 调度面的完成事件通道：worker 把任务执行的
// 终态发到 Redis Stream（schedule:completions），控制面（对账所在的调度面
// 组件组）以消费组消费并把终态落 task_persistents。它取代旧的 worker 内联
// 回写——执行节点不再写集群事实源：数据作用域随角色划分，调度面职责（含
// 终态落表）只在 LEADER/CANDIDATE 上运行（DESIGN.md D23/D24）。
//
// 通道语义是至少一次：XADD 与 XREADGROUP 之间无事务，事件重复投递（消费
// 后未确认即崩溃、接管重投）由消费端幂等消化——MarkTerminal 对非在途行
// 幂等。事件是快路径，对账是兜底：事件丢失（Stream 被裁剪、Redis 重启）
// 等于状态超时等于重扫自愈，可靠性模型与发布通道一致。
package completion

import (
	"fmt"
	"strconv"
	"time"
)

// Stream 是完成事件的 Redis Stream key（全集群共享一条：完成事件是集群级
// 事件流，不是某节点的私有队列——控制面成员切换后由新成员接管消费）。
const Stream = "schedule:completions"

// Group 是 Stream 消费组名：控制面节点同组竞争消费，一条事件只被一个成员
// 处理。消费者名是本节点 ID（接管时据此区分失联成员）。
const Group = "control"

// maxStreamLen 是 Stream 的近似裁剪上限：完成事件可由对账兜底重建终态，
// 只需覆盖正常情况下控制面消化前的积压，不要求持久完整。
const maxStreamLen = 10000

// stream 字段名（值全部为字符串；Redis stream 字段就是 string → string）。
const (
	fieldTaskID      = "task_id"
	fieldUUID        = "uuid"
	fieldResource    = "resource"
	fieldExecVersion = "exec_version"
	fieldOutcome     = "outcome"
	fieldError       = "error"
	fieldNode        = "node"
	fieldFinishedAt  = "finished_at"
)

// Event 是一条完成事件：一次任务执行的终态结果。
type Event struct {
	TaskID      int64     // task_persistents.id（发布约定：签名第二 Arg）
	UUID        string    // 执行签名 UUID（= task_<id>，诊断用）
	Resource    string    // 任务资源名
	ExecVersion int64     // 执行版本（认领时递增；0 = 未启用版本校验）
	Outcome     string    // 终态类别：OutcomeSucceeded / OutcomeFailed
	Error       string    // 失败信息，成功为空
	Node        string    // 执行节点 ID（诊断用）
	FinishedAt  time.Time // 终态写入时刻
}

// 终态类别（与 queue.CompletionOutcome 的取值一致）。
const (
	OutcomeSucceeded = "succeeded"
	OutcomeFailed    = "failed"
)

// Encode 把事件编码为 stream 字段集。
func Encode(e Event) map[string]any {
	return map[string]any{
		fieldTaskID:      strconv.FormatInt(e.TaskID, 10),
		fieldUUID:        e.UUID,
		fieldResource:    e.Resource,
		fieldExecVersion: strconv.FormatInt(e.ExecVersion, 10),
		fieldOutcome:     e.Outcome,
		fieldError:       e.Error,
		fieldNode:        e.Node,
		fieldFinishedAt:  strconv.FormatInt(e.FinishedAt.UnixMilli(), 10),
	}
}

// Decode 从 stream 字段集解码事件。task_id / outcome / finished_at 缺失或
// 非法即报错——缺关键字段的事件无法安全落终态，不能静默吞掉；uuid /
// resource / error / node 是诊断字段，缺失按空值处理。
func Decode(fields map[string]any) (Event, error) {
	e := Event{
		UUID:     text(fields, fieldUUID),
		Resource: text(fields, fieldResource),
		Outcome:  text(fields, fieldOutcome),
		Error:    text(fields, fieldError),
		Node:     text(fields, fieldNode),
	}
	if e.Outcome == "" {
		return Event{}, fmt.Errorf("completion: event field %s is missing", fieldOutcome)
	}
	id, err := strconv.ParseInt(text(fields, fieldTaskID), 10, 64)
	if err != nil {
		return Event{}, fmt.Errorf("completion: event field %s is not an int64: %w", fieldTaskID, err)
	}
	e.TaskID = id
	version, err := strconv.ParseInt(text(fields, fieldExecVersion), 10, 64)
	if err != nil {
		return Event{}, fmt.Errorf("completion: event field %s is not an int64: %w", fieldExecVersion, err)
	}
	e.ExecVersion = version
	ms, err := strconv.ParseInt(text(fields, fieldFinishedAt), 10, 64)
	if err != nil {
		return Event{}, fmt.Errorf("completion: event field %s is not a unix millisecond: %w", fieldFinishedAt, err)
	}
	e.FinishedAt = time.UnixMilli(ms)
	return e, nil
}

// text 取字符串字段（Redis 返回的 Values 值为 string）。
func text(fields map[string]any, key string) string {
	v, _ := fields[key].(string)
	return v
}
