//go:build !integration

package schedule

import "github.com/improvtrace/stateflux/tasks"

// exampleTasks 返回框架特性测试任务清单。测试任务源码（tasks/example/）全部
// 带 integration 构建标签，默认构建不编译它们，这里返回空；带
// -tags=integration 构建时由 example_tasks_integration.go 提供同名函数追加
// 清单（见 NewSpecs）。
func exampleTasks() []*tasks.TaskSpec {
	return nil
}
