// Package idempotency 是幂等去重实例：可观测的 Durable echo 任务（记录执行
// 即成功）。验证点：同幂等键重复落表返回已有行（一行一次执行）；同一 ID 换
// 幂等键撞主键冲突报 ErrTaskNotFound（按幂等键回查失败——当前行为的回归
// 锚点，评审 I-21）。
//
// 隔离坐标：独立测试库 stateflux_examples_idempotency / Redis db 8；手工
// 落表行 ID 经 harness.NewRowID 取种子雪花节点（号 3）。源码（除本说明）带
// integration 构建标签，需要 PostgreSQL 与 Redis（本地以 Docker 容器部署，
// 见 scripts/maintain.sh）。
package idempotency
