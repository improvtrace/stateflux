// Package recovery 是启动恢复实例：可观测的 Durable echo 任务（记录执行即
// 成功）。验证点：服务重启/停止前未执行完的任务（pending/dispatching/
// dispatched 三种在途形态），在启动后的首轮对账被重新 dispatch 并执行收敛
// （Redis 状态全丢也不依赖任何 Redis 记录，SignatureUUID = task_{id} 协议）。
//
// 隔离坐标：独立测试库 stateflux_examples_recovery / Redis db 4。源码（除
// 本说明）带 integration 构建标签，需要 PostgreSQL 与 Redis（本地以 Docker
// 容器部署，见 scripts/maintain.sh）。
package recovery
