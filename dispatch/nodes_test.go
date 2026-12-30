package dispatch

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/improvtrace/stateflux/queue"
)

// captureLogs 把进程级 logger 换成写入缓冲区的 DEBUG handler，返回读取函数，
// 测试结束后恢复。节点表的变化日志是断言依据。
func captureLogs(t *testing.T) func() string {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() string { return buf.String() }
}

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

// TestDiffNodes 断言节点表对比：增删节点给出概览（角色/IP/在线状态），留存
// 节点列出字段级变化（上下线、角色、IP），无变化时三个切片均为空；输出按
// 节点 ID 排序，多次对比结果稳定。
func TestDiffNodes(t *testing.T) {
	prev := map[string]Node{
		"node-1": {Id: "node-1", Role: RoleFollower, Online: true, Ip: "10.0.0.1"},
		"node-2": {Id: "node-2", Role: RoleLeader, Online: true, Ip: "10.0.0.2"},
		"node-3": {Id: "node-3", Role: RoleFollower, Online: false, Ip: "10.0.0.3"},
	}

	// 无变化：三个切片均为空
	joined, left, changed := diffNodes(prev, prev)
	assert.Empty(t, joined)
	assert.Empty(t, left)
	assert.Empty(t, changed)

	// 增删 + 上下线 + 角色变化，一次覆盖三类
	curr := map[string]Node{
		"node-1": {Id: "node-1", Role: RoleFollower, Online: false, Ip: "10.0.0.1"}, // 下线
		"node-2": {Id: "node-2", Role: RoleCandidate, Online: true, Ip: "10.0.0.9"}, // 角色 + IP 双变化
		"node-4": {Id: "node-4", Role: RoleFollower, Online: true, Ip: "10.0.0.4"},  // 新增
	}
	joined, left, changed = diffNodes(prev, curr)
	assert.Equal(t, []string{"node-4(FOLLOWER, 10.0.0.4, online)"}, joined)
	assert.Equal(t, []string{"node-3(FOLLOWER, 10.0.0.3, offline)"}, left)
	assert.Equal(t, []string{
		"node-1: online→offline",
		"node-2: role LEADER→CANDIDATE, ip 10.0.0.2→10.0.0.9",
	}, changed)

	// 上线
	joined, left, changed = diffNodes(
		map[string]Node{"node-1": {Id: "node-1", Role: RoleFollower, Ip: "10.0.0.1"}},
		map[string]Node{"node-1": {Id: "node-1", Role: RoleFollower, Online: true, Ip: "10.0.0.1"}})
	assert.Empty(t, joined)
	assert.Empty(t, left)
	assert.Equal(t, []string{"node-1: offline→online"}, changed)
}

// TestNodeTableChangeLog 断言节点表刷新的变化日志：首次刷新是基线不记变更；
// 重取结果一致不记；有变化才以 Info 输出增删与字段级变化摘要。
func TestNodeTableChangeLog(t *testing.T) {
	logs := captureLogs(t)
	ctx := context.Background()
	nodes := ClusterNodes{LocalID: "node-1", Nodes: []Node{
		{Id: "node-1", Role: RoleLeader, Online: true, Ip: "10.0.0.1"},
		{Id: "node-2", Role: RoleFollower, Online: true, Ip: "10.0.0.2"},
	}}
	d := &fakeDiscoverer{nodes: nodes}
	nt := newNodeTable(d)

	// 首次刷新：基线，无变更日志
	_, err := nt.get(ctx)
	assert.NoError(t, err)
	assert.NotContains(t, logs(), "node table changed", "首次刷新不记变更")

	// 重取一致：不记变更
	nt.mu.Lock()
	nt.fetched = time.Now().Add(-nodeTableTTL - time.Second)
	nt.mu.Unlock()
	_, err = nt.get(ctx)
	assert.NoError(t, err)
	assert.NotContains(t, logs(), "node table changed", "结果一致不记变更")

	// node-2 下线 + node-3 加入：记变更
	d.nodes.Nodes = []Node{
		nodes.Nodes[0], // node-1 不变
		{Id: "node-2", Role: RoleFollower, Online: false, Ip: "10.0.0.2"},
		{Id: "node-3", Role: RoleFollower, Ip: "10.0.0.3"},
	}
	nt.mu.Lock()
	nt.fetched = time.Now().Add(-nodeTableTTL - time.Second)
	nt.mu.Unlock()
	_, err = nt.get(ctx)
	assert.NoError(t, err)
	out := logs()
	assert.Contains(t, out, `level=INFO msg="dispatch: cluster node table changed"`)
	assert.Contains(t, out, `joined="[node-3(FOLLOWER, 10.0.0.3, offline)]"`)
	assert.Contains(t, out, `changed="[node-2: online→offline]"`)
	assert.Contains(t, out, "nodes=3 online=1")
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
