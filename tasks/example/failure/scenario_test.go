//go:build integration

// scenario_test.go 失败收敛用例：重试耗尽仍失败后，由对账按 backend FAILURE
// 收敛为 failed。
package failure

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// TestFailure 失败重试与终态收敛：执行内重试（Retries）耗尽后仍失败，
// 行保持 dispatched（失败不内联回写），由对账按 backend FAILURE 收敛为
// failed。
func TestFailure(t *testing.T) {
	h := harness.Setup(t, DBName, RedisDB)
	h.Reset(t)

	rec := harness.NewRecorder()
	rt := h.StartRuntime(t, []*tasks.TaskSpec{Spec(rec)})
	defer rt.Stop()

	id := h.SeedRow(t, Resource, []byte(`{"n":1}`), "failure-1")

	// Retries=1 → 共执行 2 次后终败
	harness.WaitFor(t, "重试耗尽（共执行 2 次）", harness.WaitRetry, func() bool { return rec.Count() == 2 })
	row := h.GetRow(t, id)
	assert.Equal(t, states.TaskPhaseDispatched, row.Phase, "失败不内联回写，保持 dispatched")
	assert.Equal(t, states.TaskOutcomeUnset, row.Outcome)

	// 回拨 updated_at（越过 30s 对账下限），对账按 backend FAILURE 收敛
	h.AgeRows(t)
	harness.WaitFor(t, "对账收敛为 failed", harness.WaitDefault, func() bool {
		return h.CountTerminal(t, Resource, states.TaskOutcomeFailed) == 1
	})
	row = h.GetRow(t, id)
	assert.Equal(t, states.TaskOutcomeFailed, row.Outcome)
	assert.NotEmpty(t, row.ErrorSummary)
	assert.NotNil(t, row.FinishedAt)
}
