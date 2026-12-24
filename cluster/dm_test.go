package cluster

import (
	"context"
	"net"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	dmpb "github.com/improvtrace/stateflux/api/dm"
	"github.com/improvtrace/stateflux/dispatch"
)

const localDMKey = "local-dm-key"

// localDM 是 dm 桩：返回固定的 node_id 与单节点表，服务密钥校验与真实 dm 一致。
type localDM struct {
	dmpb.UnimplementedServiceServiceServer
	nodeID string
}

func (s localDM) ListClusterNodesStatus(ctx context.Context, _ *emptypb.Empty) (*dmpb.ListClusterNodesStatusResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get(fieldServiceKey)) == 0 || md.Get(fieldServiceKey)[0] != localDMKey {
		return nil, status.Error(codes.Unauthenticated, "service_key validation failed")
	}
	return &dmpb.ListClusterNodesStatusResponse{
		NodeId: s.nodeID,
		Nodes: []*dmpb.ListClusterNodesStatusResponse_Node{{
			Id:     s.nodeID,
			Ip:     "localhost",
			Role:   "LEADER",
			Online: true,
		}},
	}, nil
}

// startLocalDM 在临时目录的 unix socket 上启动 dm 桩，返回 socket 路径。
func startLocalDM(t *testing.T, nodeID string) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "dm.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("监听 dm socket 失败: %v", err)
	}
	srv := grpc.NewServer()
	dmpb.RegisterServiceServiceServer(srv, localDM{nodeID: nodeID})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return sock
}

// TestListClusterNodes 断言节点表与本节点 ID 均取自 ListClusterNodesStatus
// 响应：node_id → LocalID、nodes 逐字段映射；服务密钥经拦截器携带，缺密钥
// 的请求被真实路径拒绝；连接失败（socket 不存在）报错。
func TestListClusterNodes(t *testing.T) {
	ctx := context.Background()

	d := NewDM(startLocalDM(t, "node-2"), localDMKey)
	defer func() { assert.NoError(t, d.Close()) }()
	got, err := d.ListClusterNodes(ctx)
	assert.NoError(t, err)
	assert.Equal(t, "node-2", got.LocalID)
	assert.Len(t, got.Nodes, 1)
	assert.Equal(t, dispatch.Node{Id: "node-2", Ip: "localhost", Role: "LEADER", Online: true}, got.Nodes[0])

	// Close 后重连：懒连接恢复，幂等 Close 不报错
	assert.NoError(t, d.Close())
	got, err = d.ListClusterNodes(ctx)
	assert.NoError(t, err)
	assert.Equal(t, "node-2", got.LocalID)

	bad := NewDM(startLocalDM(t, "node-1"), "wrong-key")
	_, err = bad.ListClusterNodes(ctx)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	absent := NewDM(filepath.Join(t.TempDir(), "absent.sock"), localDMKey)
	_, err = absent.ListClusterNodes(ctx)
	assert.Error(t, err)
	assert.NoError(t, absent.Close())
}

// TestLocalNodeID 断言 dispatch.LocalNodeID 取 ClusterNodes 的 LocalID：
// 空值即报错（没有节点标识就无法确定分节点队列）。
func TestLocalNodeID(t *testing.T) {
	ctx := context.Background()

	id, err := dispatch.LocalNodeID(ctx, NewDM(startLocalDM(t, "node-2"), localDMKey))
	assert.NoError(t, err)
	assert.Equal(t, "node-2", id)

	// 桩返回空 node_id → LocalID 为空 → 报错
	empty := NewDM(startLocalDM(t, ""), localDMKey)
	_, err = dispatch.LocalNodeID(ctx, empty)
	assert.ErrorContains(t, err, "empty local node id")
}
