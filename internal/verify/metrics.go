// Package verify 是运行态验证的纯逻辑：/metrics 文本解析、期望表求值、JSON
// 日志扫描与连接串辅助。编排（构建二进制、起进程、建库删库）在 cmd/verify——
// 它带 integration 构建标签以导入特性测试任务；本包不带标签，单测随 make test
// 运行。
package verify

import (
	"fmt"
	"strconv"
	"strings"
)

// Sample 是抓取结果里的一个序列：指标名、标签集与值。
type Sample struct {
	Name   string
	Labels map[string]string
	Value  float64
}

// Metrics 是一次 /metrics 抓取的快照，保留每个序列的标签集。
type Metrics struct {
	series []Sample
}

// ParseMetrics 解析 Prometheus 文本格式的抓取结果：忽略注释行与可选的
// 时间戳列，标签值按文本格式转义规则还原。遇到无法解析的行即报错——验证
// 的断言全部建立在抓取结果上，静默跳过会让「指标为 0」被误判为通过。
func ParseMetrics(text string) (*Metrics, error) {
	m := &Metrics{}
	for _, raw := range strings.Split(text, "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		sample, err := parseSample(line)
		if err != nil {
			return nil, err
		}
		m.series = append(m.series, sample)
	}
	return m, nil
}

// parseSample 解析一行 `name{labels} value [timestamp]` 或 `name value`。
func parseSample(line string) (Sample, error) {
	sample := Sample{Labels: map[string]string{}}
	rest := ""
	if i := strings.IndexByte(line, '{'); i >= 0 {
		sample.Name = line[:i]
		var err error
		rest, err = parseLabels(line[i+1:], sample.Labels)
		if err != nil {
			return sample, err
		}
	} else {
		sample.Name, rest, _ = strings.Cut(line, " ")
	}
	// rest 形如 " 12 [timestamp]" 或 " 12"：只取数值列
	valueText, _, _ := strings.Cut(strings.TrimSpace(rest), " ")
	value, err := strconv.ParseFloat(valueText, 64)
	if err != nil {
		return sample, fmt.Errorf("verify: metric %q: invalid value: %w", sample.Name, err)
	}
	sample.Value = value
	return sample, nil
}

// parseLabels 解析 `k="v",k2="v2"} value` 形式的前缀：读到大括号内的成对
// 引号为止（标签值里的 `}` 不算结束），返回右大括号之后的部分。
func parseLabels(s string, out map[string]string) (rest string, err error) {
	for {
		s = strings.TrimLeft(s, " ,")
		if strings.HasPrefix(s, "}") {
			return s[1:], nil
		}
		key, tail, ok := strings.Cut(s, "=")
		if !ok {
			return "", fmt.Errorf("verify: malformed label in %q", s)
		}
		tail = strings.TrimLeft(tail, " ")
		if !strings.HasPrefix(tail, `"`) {
			return "", fmt.Errorf("verify: label %q: value must be quoted", key)
		}
		var value strings.Builder
		i := 1
		closed := false
		for ; i < len(tail); i++ {
			c := tail[i]
			if c == '\\' && i+1 < len(tail) {
				i++
				switch tail[i] {
				case 'n':
					value.WriteByte('\n')
				case 't':
					value.WriteByte('\t')
				default: // \" 与 \\ 以及其他转义：取原字符
					value.WriteByte(tail[i])
				}
				continue
			}
			if c == '"' {
				closed = true
				break
			}
			value.WriteByte(c)
		}
		if !closed {
			return "", fmt.Errorf("verify: label %q: unterminated value", key)
		}
		out[strings.TrimSpace(key)] = value.String()
		s = tail[i+1:]
	}
}

// matches 判断样本的标签集是否包含 want 的全部键值（want 为空即匹配任意）。
func matches(s Sample, want map[string]string) bool {
	for k, v := range want {
		if s.Labels[k] != v {
			return false
		}
	}
	return true
}

// Sum 返回指标在给定标签集上的取值之和：所有带这些标签的序列都计入（标签
// 集为空即该指标的全部序列）。指标不存在时为 0。
func (m *Metrics) Sum(name string, labels map[string]string) float64 {
	var sum float64
	for _, s := range m.series {
		if s.Name == name && matches(s, labels) {
			sum += s.Value
		}
	}
	return sum
}

// Has 报告是否存在带给定标签集的该指标序列。
func (m *Metrics) Has(name string, labels map[string]string) bool {
	for _, s := range m.series {
		if s.Name == name && matches(s, labels) {
			return true
		}
	}
	return false
}

// HasLabel 报告是否有任意指标带 `label="value"`。
func (m *Metrics) HasLabel(label, value string) bool {
	for _, s := range m.series {
		if s.Labels[label] == value {
			return true
		}
	}
	return false
}
