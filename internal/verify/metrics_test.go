package verify

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sampleScrape 是 /metrics 文本的样例：注释、无标签序列、带多组标签的同类
// 序列、可选时间戳列，以及含转义与 `}` 的标签值。
const sampleScrape = `# HELP stateflux_cron_ticks_total cron ticks
# TYPE stateflux_cron_ticks_total counter
stateflux_cron_ticks_total{resource="example_cron_batch"} 6
stateflux_cron_ticks_total{resource="sayhello"} 11
stateflux_task_executions_total{resource="example_cron_batch",result="succeeded"} 30 1700000000000
stateflux_publish_errors_total 0
stateflux_up 1
weird{escaped="a\"b}c",other="x\\y"} 1.5

`

func TestParseMetrics(t *testing.T) {
	m, err := ParseMetrics(sampleScrape)
	require.NoError(t, err)

	assert.Equal(t, 6.0, m.Sum("stateflux_cron_ticks_total", map[string]string{"resource": "example_cron_batch"}))
	assert.Equal(t, 17.0, m.Sum("stateflux_cron_ticks_total", nil), "空标签集即全部序列求和")
	assert.Equal(t, 0.0, m.Sum("missing_metric", nil), "指标不存在为 0")
	assert.True(t, m.Has("stateflux_up", nil))
	assert.False(t, m.Has("stateflux_up", map[string]string{"resource": "x"}))
	assert.True(t, m.HasLabel("resource", "sayhello"))
	assert.False(t, m.HasLabel("resource", "example_disabled"))
	assert.Equal(t, 1.5, m.Sum("weird", map[string]string{"escaped": `a"b}c`, "other": `x\y`}),
		"标签值转义还原，其中的 } 不当作结束")
}

func TestParseMetricsRejectsMalformedLines(t *testing.T) {
	cases := map[string]string{
		"值不是数字":   "name notanumber",
		"标签值未加引号": `name{k=v} 1`,
		"标签值未闭合":  `name{k="unterminated} 1`,
		"缺少数值列":   "name{a=\"b\"}",
	}
	for name, text := range cases {
		_, err := ParseMetrics(text)
		assert.Error(t, err, name)
	}
}

// mustParse 解析抓取文本，失败即终止用例。
func mustParse(t *testing.T, text string) *Metrics {
	t.Helper()
	m, err := ParseMetrics(text)
	require.NoError(t, err)
	return m
}
