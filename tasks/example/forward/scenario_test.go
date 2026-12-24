//go:build integration

// scenario_test.go 持久化转发用例：生产方发布带 AttributePersistent 的签名，
// leader 落表重发内层并成功收敛。
package forward

import (
	"testing"
	"time"

	"github.com/bwmarrin/snowflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/cluster"
	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/queue"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks"
	"github.com/improvtrace/stateflux/tasks/example/harness"
	"github.com/improvtrace/stateflux/tasks/persistents"
)

// forwardNode 生成内层签名的任务 ID（实例独占雪花节点号，避免 ID 冲突）。
var forwardNode, _ = snowflake.NewNode(5)

// TestForward 持久化转发：生产方只经 Dispatcher 发布带 AttributePersistent
// 标记的签名，签名被包装成 persistent_forward 投递给 leader（dm 桩的
// NodeName，也是唯一节点）；leader 侧 tasks/persistents 先落 task_persistents
// 再重新发布内层签名，内层任务执行成功后行收敛为 terminal succeeded。
// Dispatch 返回的 AsyncResult 可查询转发任务状态。
func TestForward(t *testing.T) {
	h := harness.Setup(t, DBName, RedisDB)
	h.Reset(t)

	rec := harness.NewRecorder()

	// 生产方：独立 queue 连接 + Dispatcher（同一 Redis 与 dm 桩，不注册 handler）
	qcnf := &queue.Config{DefaultQueue: dispatch.QueueName("producer", harness.NodeName)}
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
	rt := h.StartRuntime(t, []*tasks.TaskSpec{
		Spec(rec),
		persistents.Spec(persistents.New(h.Repo, producer, harness.NodeName)),
	})
	defer rt.Stop()

	payload := []byte(`{"n":99}`)
	id := forwardNode.Generate().Int64()
	sig := &queue.Signature{
		UUID: states.SignatureUUID(id),
		Name: Resource,
		Args: []queue.Arg{
			{Type: "string", Value: string(payload)},
			{Type: "int64", Value: id},
		},
		Headers: queue.Headers{
			dispatch.AttributeResource:   Resource,
			dispatch.AttributePersistent: true,
		},
	}

	// Dispatch 返回转发任务的 AsyncResult：可查询状态（转发被 leader 处理成功）
	result, err := producer.Dispatch(h.Ctx, sig)
	require.NoError(t, err)
	require.NotNil(t, result)
	_, err = result.GetWithTimeout(h.Ctx, harness.WaitDefault, 100*time.Millisecond)
	require.NoError(t, err)

	// 内层任务由 leader 落表后重发执行，成功回写终态
	harness.WaitFor(t, "转发落表的内层任务执行成功", harness.WaitDefault, func() bool {
		return h.CountTerminal(t, Resource, states.TaskOutcomeSucceeded) == 1
	})
	row := h.GetRow(t, id)
	assert.Equal(t, states.TaskPhaseTerminal, row.Phase)
	assert.Equal(t, states.TaskOutcomeSucceeded, row.Outcome)
	assert.Equal(t, Resource, row.Resource)
	assert.JSONEq(t, string(payload), string(row.Payload))
	assert.Equal(t, 1, rec.Count(), "内层任务应恰好执行一次")
}
