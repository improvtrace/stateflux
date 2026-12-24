// Package failure 是恒败的 Durable 任务实例：记录执行后恒返回错误，
// Retries=1 执行内重试耗尽仍失败（共执行 2 次）。验证点：失败不内联回写
// （行保持 dispatched），终态由对账按 backend FAILURE 收敛为 failed
// （ErrorSummary/FinishedAt 齐备）。
//
// 隔离坐标：独立测试库 stateflux_examples_failure / Redis db 3。源码（除本
// 说明）带 integration 构建标签，需要 PostgreSQL 与 Redis（本地以 Docker
// 容器部署，见 scripts/maintain.sh）。
package failure
