package dispatch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/improvtrace/stateflux/queue"
)

// fakeDiscoverer 是集群节点发现的内存假实现：返回预置结果或错误，记录调用
// 次数供缓存行为断言。
type fakeDiscoverer struct {
	nodes ClusterNodes
	err   error
	calls int
}

func (f *fakeDiscoverer) ListClusterNodes(context.Context) (ClusterNodes, error) {
	f.calls++
	if f.err != nil {
		return ClusterNodes{}, f.err
	}
	return f.nodes, nil
}

// TestNodeTableCache 断言节点表的 TTL 缓存语义：TTL 内命中缓存不重取；
// 失效后重取并包含离线节点（完整视图，过滤由 matchNodes 做）；刷新失败
// 保留旧表但返回错误，调用方据此中止本次发布。
func TestNodeTableCache(t *testing.T) {
	ctx := context.Background()
	d := &fakeDiscoverer{nodes: ClusterNodes{
		LocalID: "node-1",
		Nodes: []Node{
			{Id: "node-1", Online: true},
			{Id: "node-2", Online: true},
			{Id: "node-3", Online: false},
		},
	}}
	nt := newNodeTable(d)

	table, err := nt.get(ctx)
	assert.NoError(t, err)
	assert.Len(t, table, 3, "离线节点保留在表内")
	assert.Equal(t, 1, d.calls)

	// TTL 内：命中缓存
	_, err = nt.get(ctx)
	assert.NoError(t, err)
	assert.Equal(t, 1, d.calls)

	// TTL 过期：重取
	nt.mu.Lock()
	nt.fetched = time.Now().Add(-nodeTableTTL - time.Second)
	nt.mu.Unlock()
	table, err = nt.get(ctx)
	assert.NoError(t, err)
	assert.Len(t, table, 3)
	assert.Equal(t, 2, d.calls)

	// 刷新失败：保留旧表，错误上抛（错误包裹自发现服务）
	nt.mu.Lock()
	nt.fetched = time.Now().Add(-nodeTableTTL - time.Second)
	nt.mu.Unlock()
	d.err = errors.New("socket gone")
	_, err = nt.get(ctx)
	assert.ErrorContains(t, err, "query cluster nodes")
	assert.ErrorContains(t, err, "socket gone")
	nt.mu.Lock()
	assert.Len(t, nt.nodes, 3, "旧表不清空")
	nt.mu.Unlock()

	// 恢复后按新表刷新
	d.err = nil
	d.nodes.Nodes = []Node{{Id: "node-1", Online: true}}
	table, err = nt.get(ctx)
	assert.NoError(t, err)
	assert.Len(t, table, 1)
}

// TestLocalNodeIDViaFake 断言 LocalNodeID 的错误语义经接口生效（gRPC 实现
// 的字段映射见 cluster 包测试）。
func TestLocalNodeIDViaFake(t *testing.T) {
	ctx := context.Background()

	id, err := LocalNodeID(ctx, &fakeDiscoverer{nodes: ClusterNodes{LocalID: "node-7"}})
	assert.NoError(t, err)
	assert.Equal(t, "node-7", id)

	_, err = LocalNodeID(ctx, &fakeDiscoverer{})
	assert.ErrorContains(t, err, "empty local node id")

	_, err = LocalNodeID(ctx, &fakeDiscoverer{err: errors.New("down")})
	assert.ErrorContains(t, err, "down")
}

// TestLocalRole 断言本节点角色查询：三种角色按节点表原样返回，TTL 内命中缓存
// 不重取；本节点不在表内、节点表刷新失败都返回错误（调用方据此放弃判定）。
func TestLocalRole(t *testing.T) {
	ctx := context.Background()
	d := &fakeDiscoverer{nodes: ClusterNodes{LocalID: "node-2", Nodes: []Node{
		{Id: "node-1", Role: RoleLeader, Online: true},
		{Id: "node-2", Role: RoleCandidate, Online: true},
		{Id: "node-3", Role: RoleFollower, Online: true},
	}}}
	disp := New(nil, d)

	for id, want := range map[string]string{
		"node-1": RoleLeader, "node-2": RoleCandidate, "node-3": RoleFollower,
	} {
		role, err := disp.LocalRole(ctx, id)
		assert.NoError(t, err)
		assert.Equal(t, want, role)
	}
	assert.Equal(t, 1, d.calls, "TTL 内命中缓存")

	_, err := disp.LocalRole(ctx, "node-9")
	assert.ErrorContains(t, err, "node-9 is not in the cluster node table")

	d.err = errors.New("socket gone")
	disp.nodes.mu.Lock()
	disp.nodes.fetched = time.Now().Add(-nodeTableTTL - time.Second)
	disp.nodes.mu.Unlock()
	_, err = disp.LocalRole(ctx, "node-2")
	assert.ErrorContains(t, err, "socket gone")
}

// TestDispatcherNewViaDiscoverer 断言 New 经发现实现装配后路由可用：全链路
// 不触达 dm 传输细节。
func TestDispatcherNewViaDiscoverer(t *testing.T) {
	d := &fakeDiscoverer{nodes: ClusterNodes{Nodes: testNodes}}
	disp := New(nil, d)
	sig := &queue.Signature{UUID: "task_1", Name: "echo"}
	err := disp.attachRoutingKey(context.Background(), sig)
	assert.NoError(t, err)
	assert.Equal(t, QueueName("echo", hashPick("task_1", testNodes)), sig.RoutingKey)
}
