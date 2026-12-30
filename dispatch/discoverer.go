package dispatch

import (
	"context"
	"errors"
	"fmt"
)

// ClusterNodes 是一次集群节点发现的结果：全部节点（含离线，供节点表维护
// 完整视图）与本节点 ID。LocalID 即 dm 服务响应的 node_id——dm 服务随节点
// 部署、应答节点自身，调度器以它作为 claimed_node、worker consumerTag 与
// 分节点队列名。
type ClusterNodes struct {
	LocalID string // 本节点 ID（发现服务响应的 node_id）
	Nodes   []Node // 集群节点表，含离线节点
}

// ExtClusterDiscoverer 是集群节点发现的抽象：dispatch 只依赖本接口，不感知
// 发现服务的传输与鉴权细节（当前实现为 dm 服务的 gRPC 客户端，见 cluster
// 包；测试以内存假实现注入）。实现须并发安全。
type ExtClusterDiscoverer interface {
	// ListClusterNodes 查询集群节点表与本节点 ID。返回错误即本次发现失败，
	// 调用方（节点表）保留旧表并中止本次路由，由下轮重试。
	ListClusterNodes(ctx context.Context) (ClusterNodes, error)
}

// DiscoverClusterNodes 查询一次集群节点表并校验本节点 ID：启动时调用一次
// （先于一切装配），没有节点标识就无法确定分节点队列与 claimed_node；完整
// 节点表供启动日志输出集群全景（见 FormatClusterNodes）。
func DiscoverClusterNodes(ctx context.Context, d ExtClusterDiscoverer) (ClusterNodes, error) {
	nodes, err := d.ListClusterNodes(ctx)
	if err != nil {
		return ClusterNodes{}, fmt.Errorf("dispatch: query cluster nodes: %w", err)
	}
	if nodes.LocalID == "" {
		return ClusterNodes{}, errors.New("dispatch: discoverer returned empty local node id")
	}
	return nodes, nil
}

// LocalNodeID 经发现服务查询本节点 ID：响应携带的 LocalID。启动时调用一次
// （先于一切装配），只要节点标识不要节点表时用它；两者都要用
// DiscoverClusterNodes，一次查询。
func LocalNodeID(ctx context.Context, d ExtClusterDiscoverer) (string, error) {
	nodes, err := DiscoverClusterNodes(ctx, d)
	if err != nil {
		return "", err
	}
	return nodes.LocalID, nil
}
