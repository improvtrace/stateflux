// Package forward 是持久化转发实例：转发内层的 Durable echo 任务（记录执行
// 即成功）+ 场景内装配的独立生产方。验证点：生产方只经 Dispatcher 发布带
// AttributePersistent 标记的签名 → persistent_forward 仅投 leader → leader
// 侧 tasks/persistents 先落 task_persistents 再重新发布内层签名 → 内层任务
// 执行成功后行收敛为 terminal succeeded，Dispatch 返回的 AsyncResult 可查询
// 转发任务状态。
//
// 隔离坐标：独立测试库 stateflux_examples_forward / Redis db 5；内层签名
// 任务 ID 使用独占雪花节点号 5。源码（除本说明）带 integration 构建标签，
// 需要 PostgreSQL 与 Redis（本地以 Docker 容器部署，见 scripts/maintain.sh）。
package forward
