//go:build integration

// recorder.go 是执行记录器：线程安全地记录实例 handler 的每一次执行，供各
// 实例包断言执行次数与参数。属测试基建，随 harness 共享。
package harness

import (
	"sync"
	"time"
)

// Call 记录一次 handler 执行。
type Call struct {
	TaskID  int64
	Payload string
	At      time.Time
}

// Recorder 线程安全地记录任务实例的每一次执行，供场景断言执行次数与参数。
type Recorder struct {
	mu    sync.Mutex
	calls []Call
}

// NewRecorder 构造执行记录器。
func NewRecorder() *Recorder { return &Recorder{} }

// Record 记录一次执行（实例 handler 在执行入口调用）。
func (r *Recorder) Record(payload string, taskID int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, Call{TaskID: taskID, Payload: payload, At: time.Now()})
}

// Calls 返回已记录执行的副本（按执行顺序）。
func (r *Recorder) Calls() []Call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Call{}, r.calls...)
}

// Count 返回已记录执行次数。
func (r *Recorder) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

// CountOf 统计目标任务 ID 集合的执行次数。
func (r *Recorder) CountOf(ids []int64) int {
	want := make(map[int64]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, c := range r.calls {
		if want[c.TaskID] {
			n++
		}
	}
	return n
}
