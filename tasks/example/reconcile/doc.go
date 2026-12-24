// Package reconcile 是对账收敛实例：可观测的 Durable echo 任务（记录执行即
// 成功）。验证点：在途行（dispatched）按 backend 状态分流——SUCCESS/FAILURE
// 按终态落表（不执行）；其余状态（PENDING/STARTED/RETRY）与无记录一律回
// pending 重派，重派后真实执行一次并成功收敛（评审实验 X4 的固化）。
//
// 隔离坐标：独立测试库 stateflux_examples_reconcile / Redis db 6。源码（除
// 本说明）带 integration 构建标签，需要 PostgreSQL 与 Redis（本地以 Docker
// 容器部署，见 scripts/maintain.sh）。
package reconcile
