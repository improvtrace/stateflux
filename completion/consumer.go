// consumer.go 是完成事件的消费端：控制面成员以消费组竞争消费 Stream，
// 把终态交给 Handler 落 task_persistents。处理成功才确认（XACK）；处理
// 失败不确认，事件留在本消费者的 pending，下一轮重投或被其他成员接管
// （XAUTOCLAIM）——调度面成员切换后事件不丢、不卡在失联节点手里。
package completion

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/improvtrace/stateflux/telemetry"
)

// 消费循环的节拍参数：批量上限与阻塞读时长决定事件延迟与 Redis 往返频率；
// minIdle 是接管阈值，须大于单条事件的处理预算（落库超时重试等），避免把
// 别的成员正在处理的条目抢过来。
const (
	readBatch     = 16
	readBlock     = 5 * time.Second
	claimMinIdle  = time.Minute
	retryInterval = 500 * time.Millisecond // Redis 故障后的重试间隔
)

// Handler 处理一条完成事件（落终态、清账本）。返回 nil 才确认；返回错误
// 事件留在 pending，由本消费者下一轮重投或被其他成员接管。
type Handler func(ctx context.Context, e Event) error

// Consumer 是完成事件的消费端，控制面成员各一个。consumer 是本节点 ID，
// 用作消费者名（XAUTOCLAIM 据此接管失联成员的 pending）。
type Consumer struct {
	rdb      redis.UniversalClient
	consumer string
	handle   Handler
	block    time.Duration // XREADGROUP 阻塞时长
}

// NewConsumer 构造消费端。block <=0 取缺省 readBlock；测试可给短值加快退出。
func NewConsumer(rdb redis.UniversalClient, consumer string, handle Handler, block time.Duration) *Consumer {
	if block <= 0 {
		block = readBlock
	}
	return &Consumer{rdb: rdb, consumer: consumer, handle: handle, block: block}
}

// Run 消费完成事件直到 ctx 取消。阻塞读（BLOCK 5s）让取消在一个读周期内
// 生效；Redis 故障按固定间隔重试，不退出（控制面常驻，依赖恢复后继续）。
func (c *Consumer) Run(ctx context.Context) error {
	slog.Info("completion: consumer started", "consumer", c.consumer, "group", Group, "stream", Stream)
	defer slog.Info("completion: consumer stopped", "consumer", c.consumer)
	c.ensureGroup(ctx)
	for ctx.Err() == nil {
		c.processPending(ctx)
		c.claimStale(ctx)
		c.readBatch(ctx)
	}
	return ctx.Err()
}

// ensureGroup 建消费组（MkStream：Stream 不存在时一并创建；起点 0——组
// 建立前已产生的事件也要消费）。组已存在（BUSYGROUP）是正常路径。
func (c *Consumer) ensureGroup(ctx context.Context) {
	err := c.rdb.XGroupCreateMkStream(ctx, Stream, Group, "0").Err()
	if err == nil || strings.Contains(err.Error(), "BUSYGROUP") {
		return
	}
	telemetry.I().CompletionEventErrorsTotal.Add(ctx, 1,
		metric.WithAttributes(attribute.String(telemetry.LabelStage, "group")))
	slog.Warn("completion: failed to create consumer group", "error", err)
}

// processPending 重投本消费者自己的 pending 条目（处理失败未确认的）。
// ">" 只投新条目；自己的 pending 必须以 "0" 显式读（确认过的条目不再出现）。
// 失败条目因此以循环节拍（≈readBlock）重试，无需等接管阈值。
func (c *Consumer) processPending(ctx context.Context) {
	streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    Group,
		Consumer: c.consumer,
		Streams:  []string{Stream, "0"},
		Count:    readBatch,
	}).Result()
	if errors.Is(err, redis.Nil) { // 本消费者没有 pending
		return
	}
	if err != nil {
		if strings.Contains(err.Error(), "NOGROUP") {
			c.ensureGroup(ctx)
			return
		}
		if ctx.Err() != nil {
			return
		}
		telemetry.I().CompletionEventErrorsTotal.Add(ctx, 1,
			metric.WithAttributes(attribute.String(telemetry.LabelStage, "read")))
		slog.Warn("completion: failed to read pending completion events", "error", err)
		return
	}
	for _, stream := range streams {
		c.process(ctx, stream.Messages)
	}
}

// claimStale 接管失联消费者的 pending 条目（MinIdle 阈值内不动别人的）。
// 起点恒为 0-0：XAUTOCLAIM 自身在响应内推进已删除条目的扫描位置，小体量
// 事件流下从头扫无害。接管数量仅记日志——接管是正常操作，不计数。
func (c *Consumer) claimStale(ctx context.Context) {
	messages, _, err := c.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   Stream,
		Group:    Group,
		Consumer: c.consumer,
		MinIdle:  claimMinIdle,
		Start:    "0-0",
		Count:    readBatch,
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		telemetry.I().CompletionEventErrorsTotal.Add(ctx, 1,
			metric.WithAttributes(attribute.String(telemetry.LabelStage, "claim")))
		slog.Warn("completion: failed to claim stale entries", "error", err)
		return
	}
	if len(messages) > 0 {
		slog.Info("completion: claimed stale entries",
			"count", len(messages), "consumer", c.consumer)
	}
	c.process(ctx, messages)
}

// readBatch 阻塞读一批新事件（> 只取未投递给本组的条目）并处理。
func (c *Consumer) readBatch(ctx context.Context) {
	streams, err := c.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    Group,
		Consumer: c.consumer,
		Streams:  []string{Stream, ">"},
		Count:    readBatch,
		Block:    c.block,
	}).Result()
	if errors.Is(err, redis.Nil) { // 阻塞超时，无新事件
		return
	}
	if err != nil {
		if strings.Contains(err.Error(), "NOGROUP") { // Stream 被清空/裁剪后组可能消失，重建即可
			c.ensureGroup(ctx)
			return
		}
		if ctx.Err() != nil {
			return
		}
		telemetry.I().CompletionEventErrorsTotal.Add(ctx, 1,
			metric.WithAttributes(attribute.String(telemetry.LabelStage, "read")))
		slog.Warn("completion: failed to read completion events", "error", err)
		time.Sleep(retryInterval)
		return
	}
	for _, stream := range streams {
		c.process(ctx, stream.Messages)
	}
}

// process 逐条处理并确认：解码失败确认丢弃（坏事件无限重投会卡死消费组，
// 只能记错误交人工）；处理成功确认；处理失败不确认（留在 pending 重投或
// 被接管）。
func (c *Consumer) process(ctx context.Context, messages []redis.XMessage) {
	m := telemetry.I()
	for _, msg := range messages {
		e, err := Decode(msg.Values)
		if err != nil {
			m.CompletionEventErrorsTotal.Add(ctx, 1,
				metric.WithAttributes(attribute.String(telemetry.LabelStage, "decode")))
			slog.Error("completion: failed to decode event, dropping", "id", msg.ID, "error", err)
			c.ack(ctx, msg.ID)
			continue
		}
		if err := c.handle(ctx, e); err != nil {
			m.CompletionEventErrorsTotal.Add(ctx, 1,
				metric.WithAttributes(attribute.String(telemetry.LabelStage, "handle")))
			slog.Warn("completion: handler failed, entry stays pending",
				"task_id", e.TaskID, "resource", e.Resource, "id", msg.ID, "error", err)
			continue
		}
		c.ack(ctx, msg.ID)
		slog.Debug("completion: event handled",
			"task_id", e.TaskID, "resource", e.Resource, "outcome", e.Outcome, "id", msg.ID)
	}
}

// ack 确认一条事件。停机路径上 ctx 可能已取消，确认用脱离取消的 ctx：
// 处理已成功，取消不应把重复投递留给下一轮。
func (c *Consumer) ack(ctx context.Context, id string) {
	if err := c.rdb.XAck(context.WithoutCancel(ctx), Stream, Group, id).Err(); err != nil {
		telemetry.I().CompletionEventErrorsTotal.Add(ctx, 1,
			metric.WithAttributes(attribute.String(telemetry.LabelStage, "ack")))
		slog.Warn("completion: failed to acknowledge event", "id", id, "error", err)
	}
}
