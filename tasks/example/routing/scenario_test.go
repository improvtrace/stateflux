//go:build integration

// scenario_test.go 路由约束与选点用例：vpc 冻结、认领优先覆盖 target、直发
// 分节点路由。
package routing

import (
	"testing"

	"github.com/bwmarrin/snowflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/cluster"
	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
)

// routingNode 生成直发签名的任务 ID（实例独占雪花节点号，避免 ID 冲突）。
var routingNode, _ = snowflake.NewNode(9)

// TestRouting 路由约束与选点：
//   - vpc 约束在本节点表（dm 桩不携带节点属性）下无候选满足 → 行冻结 pending
//     （拒绝发布，由恢复通道反复重试，不静默丢弃）；
//   - 发布通道认领优先（claimed_node ∈ 候选即沿用）：target 指定其他节点也被
//     认领节点覆盖，任务在本节点执行（当前语义，评审 I-06 的回归锚点）；
//   - 绕过发布通道的直接 Dispatcher（未认领）：target 指定 node-3 生成分节点
//     路由，消息落在 node-3 队列、本节点 worker 不消费（LLen 可观测）。
func TestRouting(t *testing.T) {
	h := harness.Setup(t, DBName, RedisDB)
	h.Reset(t)

	rec := harness.NewRecorder()
	h.SetNodes(t, 3) // node-1 … node-3 全在线，本节点装成 node-1
	rt := h.StartRuntime(t, []*tasks.TaskSpec{Spec(rec)}, "node-1")
	defer rt.Stop()

	// 1) vpc 约束：候选为空，拒绝发布，行冻结 pending
	row := (&tasks.TaskSpec{Resource: Resource}).NewRow([]byte(`{"n":1}`))
	row.Id = h.NewRowID()
	row.Vpc = "vpc-x"
	constrained, err := h.Repo.Create(h.Ctx, row)
	require.NoError(t, err)

	// 2) 认领优先：target=node-3 被本节点认领（node-1）覆盖
	row = (&tasks.TaskSpec{Resource: Resource}).NewRow([]byte(`{"n":2}`))
	row.Id = h.NewRowID()
	row.Node = "node-3"
	targeted, err := h.Repo.Create(h.Ctx, row)
	require.NoError(t, err)

	harness.WaitFor(t, "认领行在本节点执行成功", harness.WaitDefault, func() bool {
		return h.CountTerminalByIds(t, []int64{targeted.Id}, states.TaskOutcomeSucceeded) == 1
	})
	assert.Equal(t, 1, rec.CountOf([]int64{targeted.Id}))
	// vpc 行由恢复通道反复重试（pending→dispatching→pending 循环），不断言
	// 瞬时相位（会撞上重派窗口），断言稳定不变量：从未被执行，且被拒后回到
	// pending（拒绝发布、不静默丢弃）
	assert.Zero(t, rec.CountOf([]int64{constrained.Id}), "vpc 约束行不应被执行")
	harness.WaitFor(t, "vpc 约束行被拒后回到 pending", harness.WaitDefault, func() bool {
		return h.GetRow(t, constrained.Id).Phase == states.TaskPhasePending
	})
	assert.Equal(t, int64(0), h.QueueLength(t, dispatch.QueueName(Resource, "node-3")),
		"发布通道认领优先，消息不落 node-3 队列")

	// 3) 直接 Dispatcher（不经发布通道认领）：target 指定 node-3 → 消息路由
	// 到 node-3 队列，本节点 worker 不消费
	qcnf := &queue.Config{DefaultQueue: dispatch.QueueName("producer", "node-1")}
	rdb := queue.NewGoRedisClient(qcnf, h.RedisAddrs, h.RedisDB)
	defer func() { _ = rdb.Close() }()
	server, err := queue.NewServer(qcnf,
		queue.NewRedisBrokerWithClient(qcnf, rdb),
		queue.NewRedisBackendWithClient(qcnf, rdb),
		queue.NewRedisLockWithClient(rdb, 1),
	)
	require.NoError(t, err)
	producerDM := cluster.NewDM(h.DMAddress, harness.DMServiceKey)
	t.Cleanup(func() { _ = producerDM.Close() })
	producer := dispatch.New(server, producerDM)

	id := routingNode.Generate().Int64()
	_, err = producer.Dispatch(h.Ctx, &queue.Signature{
		UUID: states.SignatureUUID(id),
		Name: Resource,
		Args: []queue.Arg{
			{Type: "string", Value: `{"n":3}`},
			{Type: "int64", Value: id},
		},
		Headers: queue.Headers{
			dispatch.AttributeResource:   Resource,
			dispatch.AttributeTargetNode: "node-3",
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), h.QueueLength(t, dispatch.QueueName(Resource, "node-3")),
		"未认领的直发签名按 target 生成分节点路由")
}
