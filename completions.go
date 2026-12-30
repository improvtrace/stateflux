// completions.go 是完成事件的落库处理：控制面从 Stream 消费任务终态并写入
// task_persistents。终态写入路径由此与对账（states.Reconciler）收拢——执行
// 节点不再直接写集群事实源：数据作用域随角色划分（DESIGN.md D23），任何
// 角色的节点都执行业务任务，但只有控制面活跃的节点写调度表。
package schedule

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/improvtrace/stateflux/completion"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/telemetry"
)

// newCompletionHandler 返回完成事件的落库处理器（completion.Handler）：
// 按事件终态 MarkTerminal 并清账本。至少一次语义下重复投递安全：MarkTerminal
// 对非在途行幂等，重复事件与对账并发都只落一次终态。
func newCompletionHandler(repo states.TaskPersistentRepo, ledger *states.Ledger) completion.Handler {
	return func(ctx context.Context, e completion.Event) error {
		m := telemetry.I()
		outcome, err := outcomeOf(e.Outcome)
		if err != nil {
			return err
		}
		if err := repo.MarkTerminal(ctx, e.TaskID, outcome, e.Error); err != nil {
			return fmt.Errorf("schedule: settle task %d: %w", e.TaskID, err)
		}
		m.TaskRowsTerminalTotal.Add(ctx, 1, metric.WithAttributes(
			resAttr(e.Resource), attribute.String(telemetry.LabelOutcome, e.Outcome)))
		if err := ledger.Delete(ctx, states.SignatureUUID(e.TaskID)); err != nil {
			// 加速索引清理失败不回滚终态（与发布通道同样的取舍）：对账兜底
			m.CompletionEventErrorsTotal.Add(ctx, 1,
				metric.WithAttributes(attribute.String(telemetry.LabelStage, "ledger")))
			slog.Warn("schedule: failed to delete ledger entry after settle",
				"task_id", e.TaskID, "resource", e.Resource, "error", err)
		}
		slog.Debug("schedule: completion settled",
			"task_id", e.TaskID, "resource", e.Resource, "outcome", e.Outcome,
			"node", e.Node, "uuid", e.UUID)
		return nil
	}
}

// outcomeOf 把完成事件的终态类别映射为调度侧终态。未知类别报错：事件留在
// pending 重投，不能静默吞掉无法落表的事件。
func outcomeOf(outcome string) (states.TaskOutcome, error) {
	switch outcome {
	case completion.OutcomeSucceeded:
		return states.TaskOutcomeSucceeded, nil
	case completion.OutcomeFailed:
		return states.TaskOutcomeFailed, nil
	default:
		return 0, fmt.Errorf("schedule: unknown completion outcome %q", outcome)
	}
}
