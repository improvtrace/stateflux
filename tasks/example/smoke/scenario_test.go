//go:build integration

// scenario_test.go 冒烟用例：以「待转发的持久化签名行」驱动真实入口
// schedule.Run（默认注册表 = 持久化转发消费侧 + sayhello 演示任务）。
package smoke

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/bwmarrin/snowflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks/example/harness"
	"github.com/improvtrace/stateflux/tasks/persistents"
)

// 本实例的隔离坐标：独立测试库与 Redis db（各实例包互不重叠，见 README）。
const (
	DBName  = "stateflux_examples_smoke"
	RedisDB = 1
)

// smokeNode 生成内层签名的任务 ID（实例独占雪花节点号，避免 ID 冲突）。
var smokeNode, _ = snowflake.NewNode(6)

// TestSmoke 冒烟：走 schedule.Run 真实入口（默认注册表 = 持久化转发消费
// 侧 + sayhello 演示任务），以「待转发的持久化签名行」驱动完整生命周期——
// 落表 → 启动恢复重派 → 两阶段发布 → 分节点路由 → 转发任务执行 → 成功内联
// 回写 → 停机返回 ctx.Err()。
func TestSmoke(t *testing.T) {
	h := harness.Setup(t, DBName, RedisDB)
	h.Reset(t)

	var ids []int64
	for i := 1; i <= 3; i++ {
		ids = append(ids, h.SeedRow(t, persistents.Resource, forwardPayload(t, smokeNode.Generate().Int64()), ""))
	}

	errCh, cancel := h.StartEntry(t) // 节点 ID 由入口经 cluster.DM 从 dm 桩获取

	harness.WaitFor(t, "3 行转发任务全部成功收敛", harness.WaitDefault, func() bool {
		return h.CountTerminal(t, persistents.Resource, states.TaskOutcomeSucceeded) == 3
	})
	for _, id := range ids {
		row := h.GetRow(t, id)
		assert.Equal(t, states.TaskPhaseTerminal, row.Phase, "task %d", id)
		assert.Equal(t, states.TaskOutcomeSucceeded, row.Outcome, "task %d", id)
		assert.NotNil(t, row.FinishedAt, "task %d", id)
	}

	// 停机：Run 阻塞到 ctx 取消，返回 ctx.Err()
	cancel()
	select {
	case err := <-errCh:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(harness.WaitDefault):
		t.Fatal("Run 未随 ctx 取消退出")
	}
}

// forwardPayload 构造一行转发参数：内层签名指向 persistents 资源本身，但
// payload 为 {}——转发器重发后内层执行因解不出内层签名而失败终态，外层转发
// 行仍按协议成功收敛。
func forwardPayload(t *testing.T, id int64) json.RawMessage {
	t.Helper()
	inner, err := json.Marshal(&queue.Signature{
		UUID: states.SignatureUUID(id),
		Name: persistents.TaskName,
		Args: []queue.Arg{
			{Type: "string", Value: "{}"},
			{Type: "int64", Value: id},
		},
		Headers: queue.Headers{dispatch.AttributeResource: persistents.Resource},
	})
	require.NoError(t, err)
	payload, err := json.Marshal(dispatch.PersistentForwardPayload{Signature: string(inner)})
	require.NoError(t, err)
	return payload
}
