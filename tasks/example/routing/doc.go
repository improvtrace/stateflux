// Package routing 是路由约束与选点实例：可观测的 Durable echo 任务 + 场景
// 内装配的独立直发生产方。验证点：vpc 约束在本节点表（dm 桩不携带节点属性）
// 下无候选满足 → 行冻结 pending（拒绝发布，由恢复通道反复重试）；发布通道
// 认领优先（claimed_node ∈ 候选即沿用，target 被覆盖——评审 I-06 的回归
// 锚点）；绕过发布通道的直接 Dispatcher 按 target 生成分节点路由（LLen 可
// 观测）。
//
// 隔离坐标：独立测试库 stateflux_examples_routing / Redis db 7；直发签名
// 任务 ID 使用独占雪花节点号 9。源码（除本说明）带 integration 构建标签，
// 需要 PostgreSQL 与 Redis（本地以 Docker 容器部署，见 scripts/maintain.sh）。
package routing
