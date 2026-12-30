package dispatch

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/improvtrace/stateflux/telemetry"
)

// Signature headers 键（Attribute 前缀，attachRoutingKey 的路由依据）：
// 组装 Signature 时写入，发布前与集群节点表匹配出目标节点。
const (
	AttributeResource = "AttributeResource" // 任务资源名（= task_persistents.resource）
	AttributeVpcs     = "AttributeVpcs"     // 可执行的 vpc 环境，多值以英文分号间隔
	AttributeRoles    = "AttributeRoles"    // 限定执行的节点角色，多值以英文分号间隔
	AttributeLabels   = "AttributeLabels"   // 要求的节点标签，map[string][]string（ParseLabels 的产物）
	// 选点偏好（pickNode）：两者都不影响候选过滤，只在候选内优先选定。
	AttributeClaimedNode = "AttributeClaimedNode" // 上次选择的节点，优先级最高
	AttributeTargetNode  = "AttributeTargetNode"  // 用户指定的节点，次于 ClaimedNode
	// 散列键：非空时取代 Signature.UUID 作哈希输入（同桶任务落到同一节点）。
	AttributeHashBucket = "AttributeHashBucket" // 哈希桶（= task_persistents.hash_bucket）
	// 执行版本：认领时随签名下发的当前执行序号，完成事件回带；终态写入按
	// 版本条件更新，迟到的旧版本事件（超时重派后的僵尸执行）被拒绝。
	AttributeExecVersion = "AttributeExecVersion"
)

// 节点角色（dm 服务约定的取值）：主 / 备 / 从。LEADER 职责：定时事件处理
// （D11）、控制面（对账/恢复重派/完成事件落表，根包 control.go，随角色启停）、
// 持久化转发只发布给 leader（persistent.go）；CANDIDATE 是热备（被 dm 提升
// 后接管控制面），FOLLOWER 是从节点（只跑执行面，永不写集群事实源，D23）。
const (
	RoleLeader    = "LEADER"
	RoleCandidate = "CANDIDATE"
	RoleFollower  = "FOLLOWER"
)

// QueueName 生成分节点任务队列名：queue:<resource>/<node>。发布侧
// （attachRoutingKey）与消费侧（worker 启动）共用此约定。
func QueueName(resource, node string) string {
	return fmt.Sprintf("queue:%s/%s", resource, node)
}

// nodeTableTTL 是节点表的固定缓存失效时间：节点上下线经 dm 侧变化后，
// 发布侧至多一个 TTL 内感知。
const nodeTableTTL = 10 * time.Second

// Node 是节点表中的一条节点记录，对齐 dm 服务 ListClusterNodesStatus 的节点
// 字段。Vpcs 为节点可执行的 vpc 环境列表、Labels 为节点标签（键 → 多值），
// 供 AttributeVpcs / AttributeLabels 匹配；两者 dm 节点信息暂未携带，待节点
// 属性扩展后填充。
type Node struct {
	Id     string              // 节点 ID
	Name   string              // 节点名称
	Ip     string              // 节点 IP
	Role   string              // 节点角色：RoleLeader / RoleCandidate / RoleFollower
	Online bool                // 是否在线
	Vpcs   []string            // 可执行的 vpc 环境，空 = 未声明（不匹配带 vpc 约束的任务）
	Labels map[string][]string // 节点标签，未声明 = 不匹配带标签约束的任务
}

// ParseLabels 解析标签串为 键 → 多值：英文分号间隔的 key=value 对，同键多次
// 出现累加为多值，空白片段忽略。例如：
//
//	"disk=ssd;zone=a;zone=b" → {"disk": ["ssd"], "zone": ["a", "b"]}
//
// 片段缺少 = 或键、值为空即报错：约束解析失败不能静默放弃，否则任务会被
// 投到不满足约束的节点。
func ParseLabels(s string) (map[string][]string, error) {
	labels := map[string][]string{}
	for _, part := range strings.Split(s, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		key, value, ok := strings.Cut(part, "=")
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		if !ok || key == "" || value == "" {
			return nil, fmt.Errorf("dispatch: label %q must be key=value", part)
		}
		labels[key] = append(labels[key], value)
	}
	return labels, nil
}

// nodeTable 是 Dispatcher 内置的集群节点表：经集群节点发现（ExtClusterDiscoverer，
// dm 服务实现，见 cluster 包）查询，按 TTL 固定时间失效，失效后首次访问时
// 重取。表为只读共享，取到空列表同样缓存一个 TTL。
type nodeTable struct {
	mu      sync.Mutex
	d       ExtClusterDiscoverer
	nodes   map[string]Node // 按 ID 索引
	fetched time.Time       // 上次刷新时间，IsZero 表示尚未取过
}

func newNodeTable(d ExtClusterDiscoverer) *nodeTable {
	return &nodeTable{d: d}
}

// get 返回节点表（只读），缓存失效时先刷新；刷新失败不清空旧表，返回错误
// 交调用方中止本次发布（持久化行由调用方回收重排，非 Durable 由下个周期
// 覆盖），下轮发布重试再刷新。
func (t *nodeTable) get(ctx context.Context) (map[string]Node, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.nodes != nil && time.Since(t.fetched) < nodeTableTTL {
		age := time.Since(t.fetched)
		slog.Debug("dispatch: node table cache hit",
			"nodes", len(t.nodes), "age", age.Truncate(time.Millisecond))
		telemetry.I().DispatchNodeTableAgeSeconds.Record(ctx, age.Seconds())
		return t.nodes, nil
	}
	m := telemetry.I()
	start := time.Now()
	discovered, err := t.d.ListClusterNodes(ctx)
	if err != nil {
		m.DispatchNodeTableRefreshesTotal.Add(ctx, 1,
			metric.WithAttributes(attribute.String(telemetry.LabelResult, "error")))
		return nil, fmt.Errorf("dispatch: query cluster nodes: %w", err)
	}
	nodes := make(map[string]Node, len(discovered.Nodes))
	online := 0
	for _, n := range discovered.Nodes {
		if n.Online {
			online++
		}
		nodes[n.Id] = n
	}
	previous := t.nodes
	t.nodes = nodes
	t.fetched = time.Now()
	m.DispatchNodeTableRefreshesTotal.Add(ctx, 1,
		metric.WithAttributes(attribute.String(telemetry.LabelResult, "ok")))
	m.DispatchNodeTableRefreshSeconds.Record(ctx, time.Since(start).Seconds())
	m.DispatchNodeTableNodes.Record(ctx, int64(online),
		metric.WithAttributes(attribute.String(telemetry.LabelState, "online")))
	m.DispatchNodeTableNodes.Record(ctx, int64(len(nodes)-online),
		metric.WithAttributes(attribute.String(telemetry.LabelState, "offline")))
	slog.Debug("dispatch: node table refreshed",
		"nodes", len(nodes), "online", online, "duration_ms", time.Since(start).Milliseconds())
	logNodeTableChange(previous, nodes, online)
	return nodes, nil
}

// logNodeTableChange 对比刷新前后的节点表，有变化时以 Info 输出变更摘要
// （增删节点、上下线、角色与属性变化）：节点表按 TTL 静默刷新，拓扑变化是
// 排查路由/主备问题的关键事件，必须留痕。首次刷新（previous 为 nil）是基线，
// 集群全景由启动日志给出，不在这里记变更。
func logNodeTableChange(previous, current map[string]Node, online int) {
	if previous == nil {
		return
	}
	joined, left, changed := diffNodes(previous, current)
	if len(joined)+len(left)+len(changed) == 0 {
		return
	}
	slog.Info("dispatch: cluster node table changed",
		"joined", joined, "left", left, "changed", changed,
		"nodes", len(current), "online", online)
}

// diffNodes 比较新旧两份节点表，给出排序后的变化摘要：joined/left 为增删
// 节点的一句话概览（id(角色, ip, 在线状态)），changed 为留存节点的变化描述
// （每节点一条 "id: 变化[, 变化]"，变化间以英文逗号间隔）。两表一致时三个
// 切片均为空。
func diffNodes(previous, current map[string]Node) (joined, left, changed []string) {
	ids := make([]string, 0, len(previous)+len(current))
	for id := range previous {
		ids = append(ids, id)
	}
	for id := range current {
		if _, ok := previous[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		prev, was := previous[id]
		curr, is := current[id]
		switch {
		case !was:
			joined = append(joined, describeNode(curr))
		case !is:
			left = append(left, describeNode(prev))
		default:
			if desc := nodeChange(prev, curr); desc != "" {
				changed = append(changed, id+": "+desc)
			}
		}
	}
	return joined, left, changed
}

// describeNode 节点的一句话概览：id(角色, ip, online|offline)，供增删节点的
// 变化描述。
func describeNode(n Node) string {
	return fmt.Sprintf("%s(%s, %s, %s)", n.Id, n.Role, n.Ip, onlineText(n.Online))
}

// nodeChange 描述单个留存节点的字段级变化（上下线、角色、名称、IP、VPC、
// 标签），多条变化以英文逗号间隔；无变化返回空串。
func nodeChange(prev, curr Node) string {
	var parts []string
	if prev.Online != curr.Online {
		parts = append(parts, onlineText(prev.Online)+"→"+onlineText(curr.Online))
	}
	if prev.Role != curr.Role {
		parts = append(parts, "role "+prev.Role+"→"+curr.Role)
	}
	if prev.Name != curr.Name {
		parts = append(parts, "name "+prev.Name+"→"+curr.Name)
	}
	if prev.Ip != curr.Ip {
		parts = append(parts, "ip "+prev.Ip+"→"+curr.Ip)
	}
	if !slices.Equal(prev.Vpcs, curr.Vpcs) {
		parts = append(parts, fmt.Sprintf("vpcs %v→%v", prev.Vpcs, curr.Vpcs))
	}
	if !labelsEqual(prev.Labels, curr.Labels) {
		parts = append(parts, fmt.Sprintf("labels %v→%v", prev.Labels, curr.Labels))
	}
	return strings.Join(parts, ", ")
}

// onlineText 在线状态的文本形式。
func onlineText(online bool) string {
	if online {
		return "online"
	}
	return "offline"
}

// labelsEqual 比较节点标签（键 → 多值）：键集合一致且各键的取值一致。
func labelsEqual(a, b map[string][]string) bool {
	if len(a) != len(b) {
		return false
	}
	for key, av := range a {
		bv, ok := b[key]
		if !ok || !slices.Equal(av, bv) {
			return false
		}
	}
	return true
}
