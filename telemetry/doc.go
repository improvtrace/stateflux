// Package telemetry 是 stateflux 的遥测包：指标契约（catalog.go——稳定名称、
// 类型、单位、标签集合与落地优先级的唯一清单）、埋点仪器集（instruments.go
// ——经 I() 取用的 otel 仪器句柄）与 SDK 装配（telemetry.go——MeterProvider
// 的 Prometheus reader + GET /metrics HTTP 端点，供 cmd/stateflux 在组件启动
// 前调用）。
//
// 库组件只依赖 otel API 与全局 provider（经 I()），Setup 是唯一的 SDK 装配
// 点。指标名不做任何转换导出（UnderscoreEscapingWithoutSuffixes）——/metrics
// 里的指标名与 catalog 契约名完全一致。
//
// 未调用 Setup 时（库使用方、测试），全局 provider 保持 no-op，埋点零开销。
package telemetry
