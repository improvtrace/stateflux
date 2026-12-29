package tasks

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/states"
)

// okHandler 满足 handler 签名约定的空实现。
func okHandler(string, int64) error { return nil }

// nullFactory 是不产出任何任务的 Factory。
type nullFactory struct{}

func (nullFactory) Generate(context.Context, int) ([]DispatchableTask, error) { return nil, nil }

// TestValidate 断言任务定义的必填项与互斥约束：Factory 只属于 Durable 任务，
// 定时触发的 Durable 任务必须由 Factory 生成批次。
func TestValidate(t *testing.T) {
	cases := []struct {
		name    string
		spec    *TaskSpec
		wantErr string // 为空表示合法
	}{
		{"非 Durable 定时直发", &TaskSpec{Resource: "a", Handler: okHandler, Cron: "@every 1s"}, ""},
		{"Durable 定时带 Factory", &TaskSpec{Resource: "a", Handler: okHandler, Durable: true, Cron: "* * * * *", Factory: nullFactory{}}, ""},
		{"Durable 无 cron（由外部提交）", &TaskSpec{Resource: "a", Handler: okHandler, Durable: true}, ""},
		{"缺 Resource", &TaskSpec{Handler: okHandler}, "Resource is required"},
		{"handler 为 nil", &TaskSpec{Resource: "a"}, "must be func(payload string, taskID int64) error"},
		{"handler 签名不符", &TaskSpec{Resource: "a", Handler: func() error { return nil }}, "must be func(payload string, taskID int64) error"},
		{"并发为负", &TaskSpec{Resource: "a", Handler: okHandler, Concurrency: -1}, "must not be negative"},
		{"非 Durable 带 Factory", &TaskSpec{Resource: "a", Handler: okHandler, Factory: nullFactory{}}, "not durable and cannot use a Factory"},
		{"Durable 定时无 Factory", &TaskSpec{Resource: "a", Handler: okHandler, Durable: true, Cron: "* * * * *"}, "must configure a Factory"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.spec.Validate()
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.wantErr)
			if tc.spec.Resource != "" {
				assert.Contains(t, err.Error(), tc.spec.Resource, "错误信息带上资源名")
			}
		})
	}
}

// TestRegistryRejectsDuplicates 断言注册表的全局唯一约束：资源名与 handler
// 注册名都不能重复；任一任务定义非法即整体失败。
func TestRegistryRejectsDuplicates(t *testing.T) {
	_, err := NewRegistry(
		&TaskSpec{Resource: "a", Handler: okHandler},
		&TaskSpec{Resource: "a", Handler: okHandler},
	)
	assert.EqualError(t, err, "tasks: duplicate resource a")

	// SignatureName 把 handler 名与资源名分离，冲突按 handler 名判定
	_, err = NewRegistry(
		&TaskSpec{Resource: "a", Handler: okHandler},
		&TaskSpec{Resource: "b", SignatureName: "a", Handler: okHandler},
	)
	assert.EqualError(t, err, "tasks: duplicate handler name a (resources a and b)")

	_, err = NewRegistry(
		&TaskSpec{Resource: "ok", Handler: okHandler},
		&TaskSpec{Handler: okHandler},
	)
	assert.ErrorContains(t, err, "tasks: Resource is required")
}

// TestNewRowDefaults 断言表行的缺省预算：超时 1 分钟、最大尝试 3 次，显式
// 值优先；行不带 ID 与幂等键，由调用方补。
func TestNewRowDefaults(t *testing.T) {
	row := (&TaskSpec{Resource: "echo"}).NewRow(json.RawMessage(`{"a":1}`))
	assert.Equal(t, "echo", row.Resource)
	assert.Equal(t, states.TaskPhasePending, row.Phase)
	assert.Equal(t, int64(time.Minute.Milliseconds()), row.TimeoutMs)
	assert.Equal(t, int32(3), row.MaxAttempts)
	assert.Equal(t, json.RawMessage(`{"a":1}`), row.Payload)
	assert.Zero(t, row.Id)
	assert.Empty(t, row.IdempotencyKey)

	row = (&TaskSpec{Resource: "echo", Timeout: 5 * time.Second, MaxAttempts: 7}).NewRow(nil)
	assert.Equal(t, int64(5000), row.TimeoutMs)
	assert.Equal(t, int32(7), row.MaxAttempts)
	assert.Empty(t, row.Payload)
}

// TestHandlerNameAndHandlers 断言 handler 注册名：缺省等于资源名，转发类
// 任务经 SignatureName 分离；Handlers 以注册名为键。
func TestHandlerNameAndHandlers(t *testing.T) {
	assert.Equal(t, "res", (&TaskSpec{Resource: "res"}).HandlerName())
	assert.Equal(t, "sig", (&TaskSpec{Resource: "res", SignatureName: "sig"}).HandlerName())

	reg, err := NewRegistry(
		&TaskSpec{Resource: "a", Handler: okHandler},
		&TaskSpec{Resource: "b", SignatureName: "alias", Handler: okHandler},
	)
	require.NoError(t, err)
	handlers := reg.Handlers()
	require.Len(t, handlers, 2)
	for _, name := range []string{"a", "alias"} {
		_, ok := handlers[name].(func(string, int64) error)
		assert.True(t, ok, "handler %s 应保持约定签名", name)
	}
}

// TestRegistryEnabled 断言 Enabled 的过滤语义：Get/Specs 保留全部定义（禁用
// 任务仍可查询），Enabled/Timed 只返回启用的——定时条目对禁用任务不注册。
func TestRegistryEnabled(t *testing.T) {
	on := &TaskSpec{Resource: "on", Enabled: true, Handler: okHandler, Cron: "@every 1s"}
	off := &TaskSpec{Resource: "off", Handler: okHandler} // 零值 = 禁用
	offCron := &TaskSpec{Resource: "off_cron", Handler: okHandler, Cron: "@every 1s"}
	reg, err := NewRegistry(on, off, offCron)
	require.NoError(t, err)

	spec, ok := reg.Get("off")
	require.True(t, ok)
	assert.False(t, spec.Enabled, "零值即禁用")
	assert.Len(t, reg.Specs(), 3, "Specs 保留全部定义")

	assert.Equal(t, []*TaskSpec{on}, reg.Enabled())
	assert.Equal(t, []*TaskSpec{on}, reg.Timed(), "禁用任务不注册 cron 条目")
}
