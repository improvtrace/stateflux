// 完成事件：worker 在框架写入任务终态（SetStateSuccess / SetStateFailure）
// 之后触发的进程内回调。监听器由装配方注册（stateflux 用它把完成事件发往
// 调度面，见根包 completion 的 Stream 通道），queue 只负责触发时机：
//   - 成功与最终失败触发（此时 backend 状态已是终态，事件与之对齐）；
//   - 重试（taskRetry / retryTaskIn）不触发——任务仍在重试预算内，非终态；
//   - 监听器返回错误或 panic 只记日志，不影响任务结果与 worker（事件丢失
//     由上层对账兜底：消息丢失 = 状态超时 = 重扫自愈）。
//
// 回调不经 OnSuccess / OnError 签名回调：那些走 SendTask 绕过路由，只会落
// 到执行节点自己的兜底队列，无法按集群角色送达调度面。
package queue

import (
	"context"
	"log/slog"
	"time"
)

// CompletionOutcome 是完成事件的终态类别，取值与 states.TaskOutcome 对齐
// （succeeded / failed；queue 层不感知 dead 等调度侧细分）。
type CompletionOutcome string

const (
	CompletionSucceeded CompletionOutcome = "succeeded"
	CompletionFailed    CompletionOutcome = "failed"
)

// Completion 是一次任务执行的终态结果。
type Completion struct {
	Outcome    CompletionOutcome // 终态类别
	Error      string            // 失败信息（handler 返回的错误串），成功为空
	FinishedAt time.Time         // 终态写入时刻
}

// CompletionListener 接收任务执行终态。sig 是刚执行完的签名（UUID/Name/
// Headers 原样携带，供上层定位表行与任务属性）；ctx 脱离 worker 的取消，
// 停机时不丢最后一次完成事件。
type CompletionListener func(ctx context.Context, sig *Signature, c Completion)

// SetCompletionListener 注册完成监听器，nil 清除。须在 worker 启动
// （LaunchAsync）之前设置，运行期不并发修改（与 SetPreTaskHandler 同约束）。
func (server *Server) SetCompletionListener(listener CompletionListener) {
	server.completionListener = listener
}

// notifyCompletion 在终态写入 backend 之后触发完成监听器。同步调用保持
// 同一 worker 内事件有序；未注册时零开销，panic 恢复为错误日志。
func (server *Server) notifyCompletion(sig *Signature, outcome CompletionOutcome, execErr error) {
	if server.completionListener == nil {
		return
	}
	c := Completion{Outcome: outcome, FinishedAt: time.Now()}
	if execErr != nil {
		c.Error = execErr.Error()
	}
	defer func() {
		if r := recover(); r != nil {
			slog.Error("queue: completion listener panicked", "task", sig.UUID, "panic", r)
		}
	}()
	server.completionListener(context.Background(), sig, c)
}
