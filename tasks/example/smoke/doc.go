// Package smoke 是冒烟实例：不自建任务，复用框架内置的 persistents（持久化
// 转发消费侧）+ sayhello 演示任务，以「待转发的持久化签名行」驱动真实入口
// schedule.Run 的完整生命周期——落表 → 启动恢复重派 → 两阶段发布 → 分节点
// 路由 → 转发任务执行 → 成功内联回写 → 停机返回 ctx.Err()。
//
// 隔离坐标：独立测试库 stateflux_examples_smoke / Redis db 1；内层签名任务
// ID 使用独占雪花节点号 6。源码（除本说明）带 integration 构建标签，需要
// PostgreSQL 与 Redis（本地以 Docker 容器部署，见 scripts/maintain.sh）。
package smoke
