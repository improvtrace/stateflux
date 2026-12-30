package queue

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// completionRecorder 收集完成事件的线程安全助手。
type completionRecorder struct {
	mu    sync.Mutex
	sigs  []*Signature
	comps []Completion
}

func (r *completionRecorder) listener(_ context.Context, sig *Signature, c Completion) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sigs = append(r.sigs, sig)
	r.comps = append(r.comps, c)
}

func (r *completionRecorder) snapshot() ([]*Signature, []Completion) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*Signature(nil), r.sigs...), append([]Completion(nil), r.comps...)
}

func TestCompletionListenerOnSuccess(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	require.NoError(t, srv.RegisterTask("echo", func(payload string, taskID int64) error {
		return nil
	}))

	rec := &completionRecorder{}
	srv.SetCompletionListener(rec.listener)
	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	sig := &Signature{UUID: "task_ok", Name: "echo", Headers: Headers{"AttributeResource": "echo"}, Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 7}}}
	_, err := srv.SendTaskWithContext(ctx, sig)
	require.NoError(t, err)

	waitUntil(t, "任务落成功终态", 5*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_ok")
		return err == nil && st.IsSuccess()
	})
	sigs, comps := rec.snapshot()
	require.Len(t, comps, 1, "成功只触发一次完成事件")
	assert.Equal(t, CompletionSucceeded, comps[0].Outcome)
	assert.Empty(t, comps[0].Error)
	assert.False(t, comps[0].FinishedAt.IsZero())
	assert.Equal(t, "task_ok", sigs[0].UUID, "事件携带原签名")
	assert.Equal(t, "echo", sigs[0].Headers["AttributeResource"])
}

func TestCompletionListenerSkipsRetryFiresOnceOnFinalOutcome(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	var attempts int
	require.NoError(t, srv.RegisterTask("flaky", func(payload string, taskID int64) error {
		attempts++
		if attempts == 1 {
			return errors.New("first attempt fails")
		}
		return nil
	}))

	rec := &completionRecorder{}
	srv.SetCompletionListener(rec.listener)
	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	// RetryCount=1：第一次失败进重试（不触发事件），第二次成功（触发一次）
	sig := &Signature{UUID: "task_flaky", Name: "flaky", RetryCount: 1, Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 1}}}
	_, err := srv.SendTaskWithContext(ctx, sig)
	require.NoError(t, err)

	waitUntil(t, "重试后落成功终态", 15*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_flaky")
		return err == nil && st.IsSuccess()
	})
	_, comps := rec.snapshot()
	require.Len(t, comps, 1, "重试不触发，只有最终成功触发一次")
	assert.Equal(t, CompletionSucceeded, comps[0].Outcome)
}

func TestCompletionListenerOnRetryExhausted(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	require.NoError(t, srv.RegisterTask("always_fail", func(payload string, taskID int64) error {
		return errors.New("permanent failure")
	}))

	rec := &completionRecorder{}
	srv.SetCompletionListener(rec.listener)
	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	sig := &Signature{UUID: "task_dead", Name: "always_fail", RetryCount: 1, Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 2}}}
	_, err := srv.SendTaskWithContext(ctx, sig)
	require.NoError(t, err)

	waitUntil(t, "重试耗尽后落失败终态", 15*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_dead")
		return err == nil && st.IsFailure()
	})
	sigs, comps := rec.snapshot()
	require.Len(t, comps, 1, "重试不触发，重试耗尽的最终失败触发一次")
	assert.Equal(t, CompletionFailed, comps[0].Outcome)
	assert.Contains(t, comps[0].Error, "permanent failure")
	assert.Equal(t, "task_dead", sigs[0].UUID)
}

func TestCompletionListenerFailureDoesNotAffectTask(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	require.NoError(t, srv.RegisterTask("echo", func(payload string, taskID int64) error {
		return nil
	}))

	// 监听器先返回错误再 panic：任务结果与后续任务都不受影响
	srv.SetCompletionListener(func(_ context.Context, sig *Signature, c Completion) {
		if sig.UUID == "task_boom" {
			panic("listener panics")
		}
	})
	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	_, err := srv.SendTaskWithContext(ctx, &Signature{UUID: "task_boom", Name: "echo", Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 1}}})
	require.NoError(t, err)
	_, err = srv.SendTaskWithContext(ctx, &Signature{UUID: "task_next", Name: "echo", Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 2}}})
	require.NoError(t, err)

	waitUntil(t, "监听器 panic 后两个任务都落成功终态", 5*time.Second, func() bool {
		st1, err1 := srv.GetBackend().GetState(ctx, "task_boom")
		st2, err2 := srv.GetBackend().GetState(ctx, "task_next")
		return err1 == nil && st1.IsSuccess() && err2 == nil && st2.IsSuccess()
	})
}

func TestSetCompletionListenerNilClears(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	require.NoError(t, srv.RegisterTask("echo", func(payload string, taskID int64) error {
		return nil
	}))

	srv.SetCompletionListener(nil)
	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	_, err := srv.SendTaskWithContext(ctx, &Signature{UUID: "task_quiet", Name: "echo", Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 1}}})
	require.NoError(t, err)
	waitUntil(t, "未注册监听器时任务照常完成", 5*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_quiet")
		return err == nil && st.IsSuccess()
	})
}
