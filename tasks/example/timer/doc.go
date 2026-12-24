// Package timer 是定时触发的实例组：定时 Durable（tick 经 Factory 落表并
// 立即发布）、定时直发（非 Durable 不过表）与禁用（Enabled=false）三个具体
// 实例，驱动定时调度语义的验证——直发 taskID 恒 0 且 payload 为固定参数；
// Durable 重复 tick 由幂等键去重；禁用任务不注册 cron 条目、零执行。
//
// 隔离坐标：独立测试库 stateflux_examples_timer / Redis db 2；Factory 行 ID
// 使用独占雪花节点号 4。源码（除本说明）带 integration 构建标签，需要
// PostgreSQL 与 Redis（本地以 Docker 容器部署，见 scripts/maintain.sh）。
package timer
