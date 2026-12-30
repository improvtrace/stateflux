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
// 按事件终态按版本落表并清账本。版本条件挡住迟到的旧执行（超时重派后僵尸
// 执行的完成事件，exec_version 已被下一任认领推进）；至少一次语义下的重复
// 投递（行已终态）安全落空。
func newCompletionHandler(repo states.TaskPersistentRepo, ledger *states.Ledger) completion.Handler {
	return func(ctx context.Context, e completion.Event) error {
		m := telemetry.I()
		outcome, err := outcomeOf(e.Outcome)
		if err != nil {
			return err
		}
		applied, err := repo.MarkTerminal(ctx, e.TaskID, outcome, e.Error, e.ExecVersion)
		if err != nil {
			return fmt.Errorf("schedule: settle task %d: %w", e.TaskID, err)
		}
		if !applied {
			// 没落上：区分迟到（行已被重派，版本已推进）与重复（行已同终态）。
			// 迟到计数告警——它是超时重派的证据；重复是至少一次投递的正常路径。
			stale, classErr := classifySettle(ctx, repo, e, outcome)
			if classErr != nil {
				return classErr
			}
			if stale {
				m.CompletionEventsStaleTotal.Add(ctx, 1, metric.WithAttributes(resAttr(e.Resource)))
				slog.Warn("schedule: stale completion event rejected",
					"task_id", e.TaskID, "resource", e.Resource, "exec_version", e.ExecVersion, "node", e.Node)
			} else {
				slog.Debug("schedule: duplicate completion event ignored",
					"task_id", e.TaskID, "resource", e.Resource, "outcome", e.Outcome)
			}
			return nil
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

// classifySettle 区分未命中的完成事件：行已终态且终态一致 = 至少一次投递的
// 重复（false）；否则 = 迟到的旧执行（true）。行已消失（不应发生）按迟到算。
func classifySettle(ctx context.Context, repo states.TaskPersistentRepo, e completion.Event, outcome states.TaskOutcome) (stale bool, err error) {
	row, err := repo.Get(ctx, e.TaskID)
	if err != nil {
		return true, fmt.Errorf("schedule: classify task %d: %w", e.TaskID, err)
	}
	return !(row.Phase == states.TaskPhaseTerminal && row.Outcome == outcome), nil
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
