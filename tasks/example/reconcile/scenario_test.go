//go:build integration

// scenario_test.go 对账收敛矩阵用例：backend 状态预置 + 首轮对账分流收敛。
package reconcile

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// TestReconcile 对账收敛矩阵（表驱动）：在途行（dispatched）按 backend 状态
// 分流——SUCCESS/FAILURE 按终态落表（不执行）；其余状态（PENDING/STARTED/
// RETRY）与无记录一律回 pending 重派，重派后真实执行一次并成功收敛。这是
// 评审实验 X4 的固化。
func TestReconcile(t *testing.T) {
	h := harness.Setup(t, DBName, RedisDB)
	h.Reset(t)

	rec := harness.NewRecorder()
	backend := h.NewQueueBackend(t)

	// 六行在途形态不经 runtime 手工构造：认领 → dispatched（均未真实执行）
	ids := make([]int64, 0, 6)
	for i := 0; i < 6; i++ {
		ids = append(ids, h.SeedRow(t, Resource, []byte(fmt.Sprintf(`{"n":%d}`, i)), ""))
	}
	claimed, err := h.Repo.ClaimPending(h.Ctx, &states.TaskPersistentClaim{
		Resources: []string{Resource}, Batch: 6, Node: "crash-node",
	})
	require.NoError(t, err)
	require.Len(t, claimed, 6)
	require.NoError(t, h.Repo.MarkDispatched(h.Ctx, ids))

	// 预置 backend 状态（除第 6 行：Redis 无记录）
	require.NoError(t, backend.SetStateSuccess(h.Ctx, &queue.Signature{UUID: states.SignatureUUID(ids[0])}, nil))
	require.NoError(t, backend.SetStateFailure(h.Ctx, &queue.Signature{UUID: states.SignatureUUID(ids[1])}, "matrix: injected"))
	require.NoError(t, backend.SetStatePending(h.Ctx, &queue.Signature{UUID: states.SignatureUUID(ids[2])}))
	require.NoError(t, backend.SetStateStarted(h.Ctx, &queue.Signature{UUID: states.SignatureUUID(ids[3])}))
	require.NoError(t, backend.SetStateRetry(h.Ctx, &queue.Signature{UUID: states.SignatureUUID(ids[4])}))

	// 回拨后启动 runtime：首轮对账收敛，无终态记录的行重派执行
	h.AgeRows(t)
	rt := h.StartRuntime(t, []*tasks.TaskSpec{Spec(rec)})
	defer rt.Stop()

	harness.WaitFor(t, "六行全部到达终态", harness.WaitDefault, func() bool {
		return h.CountTerminalByIds(t, ids, states.TaskOutcomeSucceeded)+
			h.CountTerminalByIds(t, ids, states.TaskOutcomeFailed) == 6
	})

	// SUCCESS/FAILURE 按终态落表，不重派执行
	assert.Equal(t, states.TaskOutcomeSucceeded, h.GetRow(t, ids[0]).Outcome)
	assert.Equal(t, states.TaskOutcomeFailed, h.GetRow(t, ids[1]).Outcome)
	assert.Equal(t, "matrix: injected", h.GetRow(t, ids[1]).ErrorSummary)
	// 其余状态与无记录：回 pending → 重派 → 真实执行一次 → 成功
	for _, id := range ids[2:] {
		assert.Equal(t, states.TaskOutcomeSucceeded, h.GetRow(t, id).Outcome, "task %d", id)
	}
	assert.Equal(t, 4, rec.Count(), "仅重派的 4 行被真实执行")
}
