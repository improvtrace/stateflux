//go:build integration

// scenario_test.go 幂等去重用例：同键去重与同 ID 换键的冲突语义。
package idempotency

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// TestIdempotency 幂等去重：同幂等键重复落表返回已有行（发布一次、执行
// 一次）；同一 ID 换幂等键撞主键冲突时报 ErrTaskNotFound（按幂等键回查失败，
// 当前行为的回归锚点，评审 I-21）。
func TestIdempotency(t *testing.T) {
	h := harness.Setup(t, DBName, RedisDB)
	h.Reset(t)

	rec := harness.NewRecorder()
	rt := h.StartRuntime(t, []*tasks.TaskSpec{Spec(rec)})
	defer rt.Stop()

	row := (&tasks.TaskSpec{Resource: Resource}).NewRow([]byte(`{"n":1}`))
	row.Id = h.NewRowID()
	row.IdempotencyKey = "idem-key"
	first, err := h.Repo.Create(h.Ctx, row)
	require.NoError(t, err)

	// 同键重复落表：不报错、返回已有行（新 ID 不生效）
	again := (&tasks.TaskSpec{Resource: Resource}).NewRow([]byte(`{"n":2}`))
	again.Id = h.NewRowID()
	again.IdempotencyKey = "idem-key"
	dup, err := h.Repo.Create(h.Ctx, again)
	require.NoError(t, err)
	assert.Equal(t, first.Id, dup.Id)

	// 发布一次、执行一次、收敛一次
	harness.WaitFor(t, "任务执行并成功收敛", harness.WaitDefault, func() bool {
		return h.CountTerminalByIds(t, []int64{first.Id}, states.TaskOutcomeSucceeded) == 1
	})
	assert.Equal(t, 1, rec.Count())
	assert.Equal(t, 1, h.CountRows(t, Resource), "同键不产生第二行")

	// 同一 ID 换键：主键冲突被归为幂等冲突，按新键回查不存在 → ErrTaskNotFound
	other := (&tasks.TaskSpec{Resource: Resource}).NewRow([]byte(`{"n":3}`))
	other.Id = first.Id
	other.IdempotencyKey = "idem-other"
	_, err = h.Repo.Create(h.Ctx, other)
	assert.ErrorIs(t, err, states.ErrTaskNotFound)
}
