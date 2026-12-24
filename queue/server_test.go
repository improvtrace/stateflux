package queue

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestServer 构造 miniredis 上的完整执行框架（NoUnixSignals：测试进程
// 不装信号处理器）。
func newTestServer(t *testing.T) (*Server, *testRedis) {
	t.Helper()
	tr := miniredisForTest(t)
	cnf := &Config{
		DefaultQueue:    "srv-queue",
		NoUnixSignals:   true,
		ResultsExpireIn: 60,
		Redis: &RedisConfig{
			NormalTasksPollPeriod:  20,
			DelayedTasksPollPeriod: 20,
		},
	}
	srv, err := NewServer(cnf,
		NewRedisBrokerWithClient(cnf, tr.client),
		NewRedisBackendWithClient(cnf, tr.client),
		NewRedisLockWithClient(tr.client, 1),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Shutdown() })
	return srv, tr
}

// waitUntil 以 20ms 步进轮询 cond 直到成立，超时 Fatal。
func waitUntil(t *testing.T, desc string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("等待超时（%v）: %s", timeout, desc)
}

func TestNewServerValidation(t *testing.T) {
	tr := miniredisForTest(t)
	cnf := func() *Config { return &Config{DefaultQueue: "q", NoUnixSignals: true} }
	good := func() (Broker, Backend, Lock) {
		return NewRedisBrokerWithClient(cnf(), tr.client),
			NewRedisBackendWithClient(cnf(), tr.client),
			NewRedisLockWithClient(tr.client, 1)
	}

	_, err := NewServer(nil, nil, nil, nil)
	assert.Error(t, err, "nil config")

	_, err = NewServer(&Config{NoUnixSignals: true}, nil, nil, nil)
	assert.Error(t, err, "缺 DefaultQueue")

	b, be, l := good()
	_, err = NewServer(cnf(), nil, be, l)
	assert.Error(t, err, "缺 broker")

	b, be, l = good()
	_, err = NewServer(cnf(), b, nil, l)
	assert.Error(t, err, "缺 backend")

	b, be, l = good()
	_, err = NewServer(cnf(), b, be, nil)
	assert.Error(t, err, "缺 lock")

	b, be, l = good()
	srv, err := NewServer(cnf(), b, be, l)
	require.NoError(t, err)
	assert.False(t, srv.IsTaskRegistered("anything"))
}

func TestValidateTask(t *testing.T) {
	assert.Error(t, ValidateTask(42), "非函数")
	assert.Error(t, ValidateTask(func() {}), "无返回值")
	assert.Error(t, ValidateTask(func(s string) int { return 0 }), "末位返回值不是 error")
	assert.NoError(t, ValidateTask(func(payload string, taskID int64) error { return nil }))
	assert.NoError(t, ValidateTask(func() (int, error) { return 0, nil }))
}

func TestServerEndToEndSuccess(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	var ran atomic.Int64
	require.NoError(t, srv.RegisterTask("echo", func(payload string, taskID int64) error {
		ran.Store(taskID)
		return nil
	}))

	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 2, "srv-queue").LaunchAsync(errCh)

	sig := &Signature{UUID: "task_ok", Name: "echo", Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 7}}}
	_, err := srv.SendTaskWithContext(ctx, sig)
	require.NoError(t, err)

	waitUntil(t, "任务执行并落成功终态", 5*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_ok")
		return err == nil && st.IsSuccess()
	})
	assert.Equal(t, int64(7), ran.Load(), "handler 收到第二个 Arg 作为 taskID")
}

func TestServerEndToEndFailureAndRetry(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	var attempts atomic.Int64
	require.NoError(t, srv.RegisterTask("flaky", func(payload string, taskID int64) error {
		if attempts.Add(1) == 1 {
			return errors.New("first attempt fails")
		}
		return nil
	}))

	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	// RetryCount=1：第一次失败进重试（延迟队列，斐波那契退避约 1s），第二次成功
	sig := &Signature{UUID: "task_flaky", Name: "flaky", RetryCount: 1, Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 1}}}
	_, err := srv.SendTaskWithContext(ctx, sig)
	require.NoError(t, err)

	waitUntil(t, "重试后执行成功", 15*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_flaky")
		return err == nil && st.IsSuccess()
	})
	assert.Equal(t, int64(2), attempts.Load(), "失败一次后重试一次")
}

func TestServerEndToEndRetryExhausted(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	require.NoError(t, srv.RegisterTask("always_fail", func(payload string, taskID int64) error {
		return errors.New("permanent failure")
	}))

	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	sig := &Signature{UUID: "task_dead", Name: "always_fail", RetryCount: 1, Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 2}}}
	_, err := srv.SendTaskWithContext(ctx, sig)
	require.NoError(t, err)

	waitUntil(t, "重试耗尽后落失败终态", 15*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_dead")
		return err == nil && st.IsFailure()
	})
	st, _ := srv.GetBackend().GetState(ctx, "task_dead")
	assert.Contains(t, st.Error, "permanent failure")
}

func TestServerEndToEndPanic(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	require.NoError(t, srv.RegisterTask("panic", func(payload string, taskID int64) error {
		panic("handler panics")
	}))

	errCh := make(chan error, 4)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	sig := &Signature{UUID: "task_panic", Name: "panic", Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 3}}}
	_, err := srv.SendTaskWithContext(ctx, sig)
	require.NoError(t, err)

	// panic 被框架恢复并按失败终态收敛，进程与 worker 不受影响
	waitUntil(t, "panic 落失败终态", 10*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_panic")
		return err == nil && st.IsFailure()
	})
}

func TestServerGracefulShutdownWaitsForHandler(t *testing.T) {
	srv, _ := newTestServer(t)
	ctx := context.Background()

	started := make(chan struct{})
	release := make(chan struct{})
	require.NoError(t, srv.RegisterTask("slow", func(payload string, taskID int64) error {
		close(started)
		<-release
		return nil
	}))

	errCh := make(chan error, 8)
	srv.NewCustomQueueWorker("w1", 1, "srv-queue").LaunchAsync(errCh)

	_, err := srv.SendTaskWithContext(ctx, &Signature{UUID: "task_slow", Name: "slow", Args: []Arg{{Type: "string", Value: "p"}, {Type: "int64", Value: 4}}})
	require.NoError(t, err)
	<-started

	// Shutdown 发起优雅停机：正在执行的 handler 不被打断（StopConsuming 等
	// processingWG）。Shutdown 返回的 ctx 只覆盖 cron 调度器，可能先于
	// handler 完成就 Done——执行结果以终态落表为准（轮询等待）。
	_ = srv.Shutdown()
	close(release)
	waitUntil(t, "被打断前的执行正常落成功终态", 10*time.Second, func() bool {
		st, err := srv.GetBackend().GetState(ctx, "task_slow")
		return err == nil && st.IsSuccess()
	})
}
