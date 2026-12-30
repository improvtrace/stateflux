package verify

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// isShutdownMsg 报告是否为停机流程的日志。停机由两处并发记录：queue 框架的
// 信号处理器收到 SIGINT 就打 WARN（signal received / waiting for running
// tasks…），调度器的 schedule.Run 稍后才记 "schedule: shutdown initiated"——
// 两者的先后顺序不固定。停机边界取最早出现的任一条，其后的 WARN 都属于正常
// 停机流程。
func isShutdownMsg(msg string) bool {
	switch msg {
	case "schedule: shutdown initiated",
		"signal received",
		"waiting for running tasks to finish before shutting down",
		"stop channel closed":
		return true
	}
	return false
}

// LogEntry 是一行 JSON 日志（slog JSON handler 的输出）：level 与 msg 之外
// 的键统一放进 Fields。
type LogEntry struct {
	Level  string
	Msg    string
	Fields map[string]any
}

func (e *LogEntry) UnmarshalJSON(data []byte) error {
	raw := map[string]any{}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	e.Fields = raw
	if v, ok := raw["level"].(string); ok {
		e.Level = v
		delete(raw, "level")
	}
	if v, ok := raw["msg"].(string); ok {
		e.Msg = v
		delete(raw, "msg")
	}
	return nil
}

// Str 返回字符串字段（不存在或类型不符即空串）。
func (e LogEntry) Str(key string) string {
	s, _ := e.Fields[key].(string)
	return s
}

// InList 报告字符串数组字段是否包含 value（如 "resources": ["a","b"]）。
func (e LogEntry) InList(key, value string) bool {
	items, ok := e.Fields[key].([]any)
	if !ok {
		return false
	}
	for _, item := range items {
		if s, ok := item.(string); ok && s == value {
			return true
		}
	}
	return false
}

// IsWarnOrError 报告是否为 WARN / ERROR 级别。
func (e LogEntry) IsWarnOrError() bool {
	return e.Level == "WARN" || e.Level == "ERROR"
}

// ParseLogs 解析 JSON 日志（每行一个对象）。非 JSON 行（进程意外写出的
// 纯文本）被跳过并计数，供调用方一并报告。
func ParseLogs(r io.Reader) (entries []LogEntry, skipped int, err error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024) // 单行上限 4 MiB
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var entry LogEntry
		if json.Unmarshal([]byte(line), &entry) != nil || entry.Msg == "" {
			skipped++
			continue
		}
		entries = append(entries, entry)
	}
	return entries, skipped, scanner.Err()
}

// PreShutdownIssues 返回开始停机之前的 WARN / ERROR：运行期间的任何告警
// 都不符合预期。停机边界是最早出现的停机日志（见 isShutdownMsg）。没有停机
// 日志时（进程被强杀），全部日志都算停机前。
func PreShutdownIssues(entries []LogEntry) []LogEntry {
	var issues []LogEntry
	for _, e := range entries {
		if isShutdownMsg(e.Msg) {
			break
		}
		if e.IsWarnOrError() {
			issues = append(issues, e)
		}
	}
	return issues
}

// Count 统计消息为 msg 且满足 pred 的日志行数（pred 为 nil 即只按消息）。
func Count(entries []LogEntry, msg string, pred func(LogEntry) bool) int {
	n := 0
	for _, e := range entries {
		if e.Msg != msg || (pred != nil && !pred(e)) {
			continue
		}
		n++
	}
	return n
}

// First 返回第一条消息为 msg 的日志；没有即返回 false。
func First(entries []LogEntry, msg string) (LogEntry, bool) {
	for _, e := range entries {
		if e.Msg == msg {
			return e, true
		}
	}
	return LogEntry{}, false
}

// Describe 把一组日志行压成「级别 消息」的多行文本，用于失败信息。
func Describe(entries []LogEntry) string {
	lines := make([]string, len(entries))
	for i, e := range entries {
		lines[i] = fmt.Sprintf("%s %s", e.Level, e.Msg)
	}
	return strings.Join(lines, "; ")
}
