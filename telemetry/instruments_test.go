package telemetry

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	metricdata "go.opentelemetry.io/otel/sdk/metric/metricdata"

	"go.opentelemetry.io/otel"
)

// TestInstrumentsCoverCatalog 断言 Instruments 的字段与 catalog 一一对应：
// 字段数量 = 指标数量（63），且每个字段都被构建（非 nil 接口）——防止新增
// 指标只登记 catalog、漏建仪器。
func TestInstrumentsCoverCatalog(t *testing.T) {
	catalog := Catalog()
	fields := reflect.TypeOf(Instruments{}).NumField()
	assert.Equal(t, len(catalog), fields, "Instruments 字段数应与 catalog 指标数一致")

	is, err := NewInstruments(otelNoopMeter())
	require.NoError(t, err)
	v := reflect.ValueOf(is).Elem()
	for i := 0; i < v.NumField(); i++ {
		assert.False(t, v.Field(i).IsNil(), "字段 %s 未构建", v.Type().Field(i).Name)
	}
}

// TestInstrumentNamesAndScopes 断言仪器名与 catalog 名逐一相等（导出名即契
// 约名的根基），并把每个仪器记录一次，从 SDK 收集后核对名字集合无多余、无
// 缺漏。
func TestInstrumentNamesAndScopes(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	is, err := NewInstruments(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	require.NoError(t, err)

	recordAll(ctx, is)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &rm))
	require.Len(t, rm.ScopeMetrics, 1)

	got := map[string]bool{}
	for _, m := range rm.ScopeMetrics[0].Metrics {
		got[m.Name] = true
	}
	for _, def := range Catalog() {
		assert.True(t, got[def.Name], "仪器缺失或未记录: %s", def.Name)
		delete(got, def.Name)
	}
	assert.Empty(t, got, "存在 catalog 之外的仪器: %v", got)
}

// recordAll 把每个仪器记录一次（哑值 + 空标签）。
func recordAll(ctx context.Context, is *Instruments) {
	v := reflect.ValueOf(is).Elem()
	typ := v.Type()
	for i := 0; i < v.NumField(); i++ {
		f := v.Field(i)
		switch inst := f.Interface().(type) {
		case metric.Float64Counter:
			inst.Add(ctx, 1)
		case metric.Float64Histogram:
			inst.Record(ctx, 0.1)
		case metric.Int64Gauge:
			inst.Record(ctx, 1)
		case metric.Float64Gauge:
			inst.Record(ctx, 1)
		default:
			panic("未覆盖的仪器类型: " + typ.Field(i).Name)
		}
	}
}

// otelNoopMeter 取全局（no-op）provider 的 meter：测试进程未装配 SDK 时
// I() 的行为与此一致。
func otelNoopMeter() metric.Meter {
	return otel.GetMeterProvider().Meter("test")
}
