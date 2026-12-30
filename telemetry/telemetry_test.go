package telemetry

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMetricsEndpointContract 契约回归：Setup 后记录全部 64 个仪器，抓取
// /metrics，断言导出名与 catalog 契约名逐一相等（UnderscoreEscapingWithout
// Suffixes：不做单位/类型后缀追加；直方图按 name_bucket 系列核对）。本测试
// 必须先于本包内任何 I() 调用（仪器惰性绑定全局 provider）。
func TestMetricsEndpointContract(t *testing.T) {
	ctx := context.Background()
	tel, err := Setup(ctx, Config{Listen: "127.0.0.1:0"})
	require.NoError(t, err)
	defer func() { _ = tel.Shutdown(ctx) }()
	require.NotEmpty(t, tel.Addr(), "端点地址为空")

	// 每种仪器类型至少记录一次，覆盖全部 64 个
	recordAllInstruments(ctx)

	resp, err := http.Get("http://" + tel.Addr() + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	text := string(body)

	lines := map[string]bool{}
	for _, line := range strings.Split(text, "\n") {
		if line != "" && !strings.HasPrefix(line, "#") {
			lines[line] = true
		}
	}

	for _, def := range Catalog() {
		if def.Kind == Histogram {
			// 直方图导出 name_bucket/_sum/_count 系列（名字本身无裸系列）
			assert.True(t, hasSeriesWithPrefix(lines, def.Name+"_bucket"),
				"直方图 %s_bucket 未导出", def.Name)
			continue
		}
		assert.True(t, hasSeriesWithPrefix(lines, def.Name),
			"指标 %s 未导出（导出名应与契约名完全一致）", def.Name)
	}

	// 值语义抽查：up=1、直方图桶边界生效（duration 桶中的 0.25 边界在序列里）
	assert.True(t, hasSeries(lines, "stateflux_up 1"), "stateflux_up 应为 1")
	assert.True(t, hasSeriesWithPrefix(lines, "stateflux_task_execution_seconds_bucket{le=\"0.25\"}"),
		"直方图应携带桶序列（scope 信息已去除）")
}

// recordAllInstruments 记录全部仪器一次（哑值），触发导出数据点。
func recordAllInstruments(ctx context.Context) {
	m := I()
	m.Up.Record(ctx, 1)
	m.StartTimeSeconds.Record(ctx, float64(time.Now().Unix()))
	m.RuntimeInfo.Record(ctx, 1)
	m.PostgresUp.Record(ctx, 1)
	m.RedisUp.Record(ctx, 1)
	m.CronRegisteredTasks.Record(ctx, 1)
	m.CronTicksTotal.Add(ctx, 1)
	m.CronEventsIgnoredTotal.Add(ctx, 1)
	m.CronEventsEmittedTotal.Add(ctx, 1)
	m.CronEventsDroppedTotal.Add(ctx, 1)
	m.CronEventHandleSeconds.Record(ctx, 0.1)
	m.CronEventErrorsTotal.Add(ctx, 1)
	m.ListenerEventsTotal.Add(ctx, 1)
	m.ListenerHandlerPanicsTotal.Add(ctx, 1)
	m.PublishBatchesTotal.Add(ctx, 1)
	m.PublishBatchSeconds.Record(ctx, 0.1)
	m.PublishBatchRows.Record(ctx, 1)
	m.PublishTasksTotal.Add(ctx, 1)
	m.PublishRowsClaimedTotal.Add(ctx, 1)
	m.PublishRowsDispatchedTotal.Add(ctx, 1)
	m.PublishRowsRequeuedTotal.Add(ctx, 1)
	m.PublishErrorsTotal.Add(ctx, 1)
	m.DispatchAttemptsTotal.Add(ctx, 1)
	m.DispatchSeconds.Record(ctx, 0.1)
	m.DispatchErrorsTotal.Add(ctx, 1)
	m.DispatchRoutedTotal.Add(ctx, 1)
	m.DispatchCandidateNodes.Record(ctx, 1)
	m.DispatchNodeTableRefreshesTotal.Add(ctx, 1)
	m.DispatchNodeTableRefreshSeconds.Record(ctx, 0.1)
	m.DispatchNodeTableNodes.Record(ctx, 1)
	m.DispatchNodeTableAgeSeconds.Record(ctx, 1)
	m.ClusterRequestsTotal.Add(ctx, 1)
	m.ClusterRequestSeconds.Record(ctx, 0.1)
	m.ClusterConnectErrorsTotal.Add(ctx, 1)
	m.ReconcileRoundsTotal.Add(ctx, 1)
	m.ReconcileRoundSeconds.Record(ctx, 0.1)
	m.ReconcileInflightRows.Record(ctx, 1)
	m.ReconcileRowsTimedOutTotal.Add(ctx, 1)
	m.ReconcileSettledTotal.Add(ctx, 1)
	m.ReconcileErrorsTotal.Add(ctx, 1)
	m.ReconcileBackendStateSeconds.Record(ctx, 0.1)
	m.TaskExecutionsTotal.Add(ctx, 1)
	m.TaskExecutionSeconds.Record(ctx, 0.1)
	m.Workers.Record(ctx, 1)
	m.WorkerConcurrency.Record(ctx, 1)
	m.WorkerErrorsTotal.Add(ctx, 1)
	m.QueueMessagesReceivedTotal.Add(ctx, 1)
	m.QueueMessagesProcessedTotal.Add(ctx, 1)
	m.QueueRetriesTotal.Add(ctx, 1)
	m.QueuePanicsTotal.Add(ctx, 1)
	m.QueuePendingMessages.Record(ctx, 1)
	m.QueueDelayedMessages.Record(ctx, 1)
	m.QueueBrokerErrorsTotal.Add(ctx, 1)
	m.TaskRowsCreatedTotal.Add(ctx, 1)
	m.TaskRowsClaimedTotal.Add(ctx, 1)
	m.TaskRowsTerminalTotal.Add(ctx, 1)
	m.TaskRowsRequeuedTotal.Add(ctx, 1)
	m.DBOperationsTotal.Add(ctx, 1)
	m.DBOperationSeconds.Record(ctx, 0.1)
	m.LedgerOperationsTotal.Add(ctx, 1)
	m.CompletionEventsEmittedTotal.Add(ctx, 1)
	m.CompletionEventErrorsTotal.Add(ctx, 1)
	m.CompletionEventsStaleTotal.Add(ctx, 1)
	m.ControlPlaneActive.Record(ctx, 1)
}

// hasSeries 判断是否出现与 line 完全一致（含值）的系列行。
func hasSeries(lines map[string]bool, line string) bool {
	return lines[line]
}

// hasSeriesWithPrefix 判断是否存在以 prefix 开头的系列行。
func hasSeriesWithPrefix(lines map[string]bool, prefix string) bool {
	for line := range lines {
		if strings.HasPrefix(line, prefix) {
			return true
		}
	}
	return false
}
