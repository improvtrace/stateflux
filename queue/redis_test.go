package queue

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/internal/testutil"
)

func TestRedisLock(t *testing.T) {
	ctx := context.Background()
	s, rdb := testutil.MiniredisServer(t)
	lock := NewRedisLockWithClient(rdb, 1)

	// 首次加锁成功；TTL 内他人拿不到（持锁冲突映射为领域哨兵）
	require.NoError(t, lock.Lock(ctx, "lock-a", time.Second))
	assert.ErrorIs(t, lock.Lock(ctx, "lock-a", time.Second), ErrRedisLockFailed, "TTL 内互斥")

	// ttl 非法与 nil 客户端给出领域错误而不是 panic
	assert.ErrorIs(t, lock.Lock(ctx, "lock-b", 0), ErrRedisLockFailed)
	assert.ErrorIs(t, NewRedisLockWithClient(nil, 1).Lock(ctx, "lock-c", time.Second), ErrRedisLockFailed)

	// 重试：另一把锁等待 TTL 过期后拿到（同一实例快进时间）
	acquired := make(chan error, 1)
	go func() {
		acquired <- NewRedisLockWithClient(rdb, 20).LockWithRetries(ctx, "lock-a", 200*time.Millisecond)
	}()
	s.FastForward(1200 * time.Millisecond)
	select {
	case err := <-acquired:
		assert.NoError(t, err, "TTL 过期后重试应拿到锁")
	case <-time.After(10 * time.Second):
		t.Fatal("重试未在 TTL 过期后拿到锁")
	}
}

func TestRedisLockRetryBudget(t *testing.T) {
	ctx := context.Background()
	rdb := testutil.Miniredis(t)
	// 重试预算耗尽：错误保留 ErrRedisLockFailed 哨兵
	l := NewRedisLockWithClient(rdb, 1)
	require.NoError(t, l.Lock(ctx, "lock-x", 10*time.Second))
	err := l.LockWithRetries(ctx, "lock-x", 10*time.Second)
	assert.ErrorIs(t, err, ErrRedisLockFailed)
}
