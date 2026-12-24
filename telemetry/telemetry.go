// telemetry.go 是 SDK 装配点：MeterProvider（Prometheus reader）+ GET
// /metrics HTTP 端点，供 cmd/stateflux 在组件启动前调用。指标契约与埋点
// 仪器见 catalog.go 与 instruments.go。
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/otlptranslator"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelprop "go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
)

// Config 是遥测装配参数。
type Config struct {
	// Listen 是 /metrics 的监听地址（host:port）。空 = 不暴露 HTTP 端点
	//（仪器仍然工作，只是无法抓取）。
	Listen string
}

// Telemetry 是已装配的遥测设施，Shutdown 释放端点并 flush 未导出的数据。
type Telemetry struct {
	addr   string // 实际监听地址（host:port 由内核分配时与 Listen 不同）
	server *http.Server
	mp     *sdkmetric.MeterProvider
}

// Addr 返回 /metrics 端点的实际监听地址（端点未启动或已关闭时为空）。
func (t *Telemetry) Addr() string {
	if t == nil {
		return ""
	}
	return t.addr
}

// Setup 装配 MeterProvider 与 /metrics 端点，并把全局 provider 切换为 SDK：
// 必须在一切组件启动前调用（先于首次 I()，否则仪器绑定到 no-op）。
// 返回句柄供 Shutdown；不再使用的错误一律在启动期报出。
func Setup(ctx context.Context, cfg Config) (*Telemetry, error) {
	// 独立 registry（不用全局默认），指标名即契约名：WithoutSuffixes 让导出
	// 端不做单位/类型后缀追加
	registry := prometheus.NewRegistry()
	exporter, err := otelprop.New(
		otelprop.WithRegisterer(registry),
		otelprop.WithTranslationStrategy(otlptranslator.UnderscoreEscapingWithoutSuffixes),
		// 输出只含业务指标：scope/target 元信息不导出（节点身份经
		// stateflux_runtime_info 提供，见 runtime.md）
		otelprop.WithoutScopeInfo(),
		otelprop.WithoutTargetInfo(),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: create prometheus exporter: %w", err)
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(
			attribute.String("service.name", "stateflux"),
			attribute.String("library.language", "go"),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("telemetry: build resource: %w", err)
	}
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(exporter),
		sdkmetric.WithResource(res),
	)
	otel.SetMeterProvider(mp)

	t := &Telemetry{mp: mp}
	if cfg.Listen == "" {
		slog.Info("telemetry: metrics endpoint disabled")
		return t, nil
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	t.server = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		_ = mp.Shutdown(context.Background())
		return nil, fmt.Errorf("telemetry: listen %s: %w", cfg.Listen, err)
	}
	slog.Info("telemetry: metrics endpoint started", "listen", cfg.Listen)
	t.addr = lis.Addr().String()
	go func() {
		if err := t.server.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("telemetry: metrics server failed", "error", err)
		}
	}()
	return t, nil
}

// Shutdown 关闭 /metrics 端点并 flush MeterProvider。幂等。
func (t *Telemetry) Shutdown(ctx context.Context) error {
	if t == nil {
		return nil
	}
	var firstErr error
	if t.server != nil {
		if err := t.server.Shutdown(ctx); err != nil {
			firstErr = err
		}
	}
	if err := t.mp.Shutdown(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	slog.Info("telemetry: metrics endpoint stopped")
	return firstErr
}
