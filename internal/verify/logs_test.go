package verify

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sampleLog 是一次运行的 JSON 日志样例：INFO / DEBUG / 停机前的 WARN、停机
// 日志、停机后的 WARN，以及一行非 JSON 文本。
const sampleLog = `{"time":"2026-12-29T10:54:00.001+08:00","level":"INFO","msg":"schedule: cron task registered","resource":"example_cron_batch","cron":"* * * * *"}
{"time":"2026-12-29T10:54:00.002+08:00","level":"DEBUG","msg":"schedule: disabled tasks registered but not scheduled","resources":["example_disabled","other"]}
{"time":"2026-12-29T10:54:00.003+08:00","level":"DEBUG","msg":"dispatch: routing key attached","resource":"example_routing","reason":"hash","hash_key":"7"}
{"time":"2026-12-29T10:54:01.003+08:00","level":"WARN","msg":"schedule: dependency probe failed","dependency":"redis"}
waiting for messages. to exit press CTRL+C
{"time":"2026-12-29T10:54:02.003+08:00","level":"INFO","msg":"schedule: shutdown initiated","reason":"context canceled"}
{"time":"2026-12-29T10:54:02.004+08:00","level":"WARN","msg":"stop channel closed"}
`

func TestParseLogs(t *testing.T) {
	entries, skipped, err := ParseLogs(strings.NewReader(sampleLog))
	require.NoError(t, err)
	require.Len(t, entries, 6)
	assert.Equal(t, 1, skipped, "非 JSON 行被跳过并计数")

	route := entries[2]
	assert.Equal(t, "DEBUG", route.Level)
	assert.Equal(t, "dispatch: routing key attached", route.Msg)
	assert.Equal(t, "hash", route.Str("reason"))
	assert.Equal(t, "7", route.Str("hash_key"))
	assert.Empty(t, route.Str("missing"), "不存在的字段为空串")
	assert.NotContains(t, route.Fields, "msg", "level 与 msg 不重复出现在 Fields")
	assert.True(t, entries[1].InList("resources", "example_disabled"))
	assert.False(t, entries[1].InList("resources", "nope"))
	assert.False(t, entries[0].InList("resources", "x"), "非数组字段")

	_, _, err = ParseLogs(strings.NewReader("not json at all\n"))
	require.NoError(t, err)
}

func TestPreShutdownIssues(t *testing.T) {
	entries, _, err := ParseLogs(strings.NewReader(sampleLog))
	require.NoError(t, err)

	issues := PreShutdownIssues(entries)
	require.Len(t, issues, 1, "停机后的 WARN 属于正常停机流程，不计")
	assert.Equal(t, "schedule: dependency probe failed", issues[0].Msg)
	assert.Equal(t, "redis", issues[0].Str("dependency"))
	assert.Contains(t, Describe(issues), "WARN schedule: dependency probe failed")

	// 进程被强杀（没有停机日志）：全部告警都算运行期间
	noShutdown := append(entries[:4:4], entries[5])
	require.Len(t, PreShutdownIssues(noShutdown), 2, "停机前的探活告警与停机后的 WARN 都计入")
}

func TestCountAndFirst(t *testing.T) {
	entries, _, err := ParseLogs(strings.NewReader(sampleLog))
	require.NoError(t, err)

	assert.Equal(t, 1, Count(entries, "dispatch: routing key attached", func(e LogEntry) bool {
		return e.Str("reason") == "hash" && e.Str("hash_key") != ""
	}))
	assert.Equal(t, 0, Count(entries, "dispatch: routing key attached", func(e LogEntry) bool {
		return e.Str("reason") == "claimed"
	}))
	assert.Equal(t, 2, Count(entries, "schedule: dependency probe failed", nil)+Count(entries, "stop channel closed", nil))
	assert.Equal(t, 0, Count(entries, "never logged", nil))

	first, ok := First(entries, "schedule: disabled tasks registered but not scheduled")
	require.True(t, ok)
	assert.True(t, first.InList("resources", "example_disabled"))
	_, ok = First(entries, "never logged")
	assert.False(t, ok)
}
