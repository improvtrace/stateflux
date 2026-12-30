// producer.go 是完成事件的生产端：作为 queue 完成监听器注册到执行框架，
// 把终态编码成事件 XADD 到 Stream。XADD 是异步快路径——事件发出即返回，
// 失败只记日志与指标，由对账兜底（终态延迟 ≈ 对账间隔），绝不影响任务
// 本身的结果。
package completion

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/telemetry"
)

// Producer 是完成事件的生产端，一个执行节点一个。
type Producer struct {
	rdb  redis.UniversalClient
	node string // 本节点 ID（事件回带，诊断执行来源）
}

// NewProducer 构造生产端。node 是本节点 ID（dm 查询）。
func NewProducer(rdb redis.UniversalClient, node string) *Producer {
	return &Producer{rdb: rdb, node: node}
}

// OnCompletion 实现 queue.CompletionListener：把一次任务执行的终态发布为
// 完成事件。无表行的任务（发布约定第二 Arg 的 taskID<=0，如非 Durable 直发）
// 不发事件——没有行就没有终态可落，这类任务丢了由下个周期覆盖。
func (p *Producer) OnCompletion(_ context.Context, sig *queue.Signature, c queue.Completion) {
	m := telemetry.I()
	e, ok := p.eventOf(sig, c)
	if !ok {
		return
	}
	if err := p.Emit(context.Background(), e); err != nil {
		m.CompletionEventErrorsTotal.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String(telemetry.LabelStage, "emit")))
		slog.Warn("completion: failed to emit completion event",
			"task_id", e.TaskID, "resource", e.Resource, "uuid", e.UUID, "error", err)
		return
	}
	m.CompletionEventsEmittedTotal.Add(context.Background(), 1,
		metric.WithAttributes(attribute.String(telemetry.LabelOutcome, e.Outcome)))
	slog.Debug("completion: event emitted",
		"task_id", e.TaskID, "resource", e.Resource, "outcome", e.Outcome, "uuid", e.UUID)
}

// Emit 发布一条事件（XADD，MAXLEN 近似裁剪限定 Stream 内存）。对账能从
// 在途行重建终态，Stream 不要求持久完整，裁剪掉的最老事件随对账自愈。
func (p *Producer) Emit(ctx context.Context, e Event) error {
	return p.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: Stream,
		MaxLen: maxStreamLen,
		Approx: true,
		Values: Encode(e),
	}).Err()
}

// eventOf 从完成回调组装事件：taskID 取签名第二 Arg（发布约定；worker 侧
// 经 JSON 往返后是 json.Number，与 tasks/persistents 的解析约定一致），
// resource 取 AttributeResource header（缺省 Name）。没有有效 taskID 的
// 任务无表行，返回 false 跳过。
func (p *Producer) eventOf(sig *queue.Signature, c queue.Completion) (Event, bool) {
	id := taskIDOf(sig.Args)
	if id <= 0 {
		return Event{}, false
	}
	resource := ""
	if v, ok := sig.Headers[dispatch.AttributeResource].(string); ok {
		resource = v
	}
	if resource == "" {
		resource = sig.Name
	}
	return Event{
		TaskID:      id,
		UUID:        sig.UUID,
		Resource:    resource,
		ExecVersion: execVersionOf(sig.Headers),
		Outcome:     string(c.Outcome),
		Error:       c.Error,
		Node:        p.node,
		FinishedAt:  c.FinishedAt,
	}, true
}

// taskIDOf 解析签名第二 Arg 的 taskID（发布约定 func(payload, taskID)）。
// 兼容进程内（int64）与 JSON 往返（json.Number）两种形态；其余类型视为
// 无表行。
func taskIDOf(args []queue.Arg) int64 {
	if len(args) < 2 {
		return 0
	}
	switch v := args[1].Value.(type) {
	case int64:
		return v
	case json.Number:
		id, err := v.Int64()
		if err != nil {
			return 0
		}
		return id
	default:
		return 0
	}
}

// execVersionOf 解析签名 header 携带的执行版本（dispatch.AttributeExecVersion，
// 认领时随签名下发；缺省 0 = 未启用版本校验）。
func execVersionOf(headers queue.Headers) int64 {
	v, ok := headers[dispatch.AttributeExecVersion].(string)
	if !ok {
		return 0
	}
	version, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0
	}
	return version
}
