// Package cluster 是集群节点发现的 gRPC 实现：查询 dm 服务（设备管理）的
// ListClusterNodesStatus 接口，实现 dispatch.ExtClusterDiscoverer。
//
// dm 服务随节点部署、经本地 unix socket 应答（懒连接 + 服务密钥拦截器）；
// 响应携带的 node_id 即应答节点自身，stateflux 以它作为本节点标识。proto
// 定义是 dm 服务接口的精简摘录，见 api/dm。
package cluster

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"

	dmpb "github.com/improvtrace/stateflux/api/dm"
	"github.com/improvtrace/stateflux/dispatch"
	"github.com/improvtrace/stateflux/telemetry"
)

// methodListClusterNodes 是指标的 method 标签值（metrics 契约枚举）。
const methodListClusterNodes = "list_cluster_nodes"

// fieldServiceKey 是 dm 服务内部接口的鉴权 metadata 键。
const fieldServiceKey = "service_key"

// connectTimeout 是懒连接 dm 服务的时限。
const connectTimeout = 3 * time.Second

// DM 查询集群节点的 dm 服务客户端：unix socket 懒连接 + 服务密钥拦截器
// （dm 服务监听地址即 socket 路径）。实现 dispatch.ExtClusterDiscoverer；
// 零值不可用，经 NewDM 构造。并发安全（懒连接在锁内完成）。
type DM struct {
	client     dmpb.ServiceServiceClient
	underConn  *grpc.ClientConn
	address    string
	serviceKey string

	started bool
	lock    *sync.Mutex
}

// 编译期断言：DM 实现 dispatch.ExtClusterDiscoverer。
var _ dispatch.ExtClusterDiscoverer = (*DM)(nil)

// NewDM 构造 dm 客户端，连接延迟到首次查询。
func NewDM(address, serviceKey string) *DM {
	return &DM{address: address, serviceKey: serviceKey, lock: &sync.Mutex{}}
}

// connect 懒连接 dm 服务。
func (c *DM) connect() error {
	if c.started {
		return nil
	}
	c.lock.Lock()
	defer c.lock.Unlock()
	if c.client != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(), grpc.WithContextDialer(unixConnect),
		grpc.WithUnaryInterceptor(serviceKeyInterceptor(c.serviceKey)),
	}
	slog.Debug("cluster: connecting to dm service", "address", c.address)
	conn, err := grpc.DialContext(ctx, c.address, opts...)
	if err != nil {
		slog.Error("cluster: failed to connect to dm service", "address", c.address, "error", err)
		return err
	}
	c.underConn = conn
	c.client = dmpb.NewServiceServiceClient(conn)
	c.started = true
	slog.Info("cluster: connected to dm service", "address", c.address)
	return nil
}

// ListClusterNodes 查询集群节点表与本节点 ID（实现 dispatch.ExtClusterDiscoverer）：
// dm 的 ListClusterNodesStatus 响应整体映射为 dispatch.ClusterNodes，节点字段
// 原样搬运（Vpcs/Labels 为 dm 暂未提供的节点属性，保持未声明——带该约束的
// 任务不匹配节点，见 dispatch.Node）。
func (c *DM) ListClusterNodes(ctx context.Context) (dispatch.ClusterNodes, error) {
	if err := c.connect(); err != nil {
		telemetry.I().ClusterConnectErrorsTotal.Add(ctx, 1)
		return dispatch.ClusterNodes{}, err
	}
	m := telemetry.I()
	start := time.Now()
	resp, err := c.client.ListClusterNodesStatus(ctx, &emptypb.Empty{})
	attrs := metric.WithAttributes(
		attribute.String(telemetry.LabelMethod, methodListClusterNodes),
		attribute.String(telemetry.LabelResult, resultAttr(err)))
	m.ClusterRequestsTotal.Add(ctx, 1, attrs)
	m.ClusterRequestSeconds.Record(ctx, time.Since(start).Seconds(),
		metric.WithAttributes(attribute.String(telemetry.LabelMethod, methodListClusterNodes)))
	if err != nil {
		return dispatch.ClusterNodes{}, err
	}
	nodes := make([]dispatch.Node, 0, len(resp.GetNodes()))
	for _, n := range resp.GetNodes() {
		nodes = append(nodes, Node(n))
	}
	slog.Debug("cluster: dm request completed",
		"method", methodListClusterNodes, "nodes", len(nodes),
		"duration_ms", time.Since(start).Milliseconds())
	return dispatch.ClusterNodes{LocalID: resp.GetNodeId(), Nodes: nodes}, nil
}

// resultAttr 把错误映射为 result 标签值（ok/error）。
func resultAttr(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}

// Close 关闭底层连接；连接尚未建立时为空操作。幂等，可重复调用。
func (c *DM) Close() error {
	c.lock.Lock()
	defer c.lock.Unlock()
	if c.underConn != nil {
		_ = c.underConn.Close()
	}
	c.underConn = nil
	c.client = nil
	c.started = false
	return nil
}

// serviceKeyInterceptor 为出站请求附加服务密钥（metadata: service_key）。
func serviceKeyInterceptor(key string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx = metadata.AppendToOutgoingContext(ctx, fieldServiceKey, key)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// unixConnect 拨号 unix socket。
func unixConnect(ctx context.Context, address string) (net.Conn, error) {
	unixAddress, err := net.ResolveUnixAddr("unix", address)
	if err != nil {
		return nil, err
	}
	return net.DialUnix("unix", nil, unixAddress)
}

// Node 把 dm 响应的节点消息映射为 dispatch.Node（字段一一对应）。
func Node(n *dmpb.ListClusterNodesStatusResponse_Node) dispatch.Node {
	return dispatch.Node{
		Id:     n.GetId(),
		Name:   n.GetName(),
		Ip:     n.GetIp(),
		Role:   n.GetRole(),
		Online: n.GetOnline(),
	}
}
