package queue

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/internal/testutil"
)

func TestBackendStateLifecycle(t *testing.T) {
	ctx := context.Background()
	rdb := testutil.Miniredis(t)
	b := NewRedisBackendWithClient(&Config{DefaultQueue: "q"}, rdb)
	sig := &Signature{UUID: "task_life", Name: "echo"}

	// 初始 PENDING → RECEIVED → STARTED → SUCCESS
	require.NoError(t, b.SetStatePending(ctx, sig))
	st, err := b.GetState(ctx, sig.UUID)
	require.NoError(t, err)
	assert.Equal(t, StatePending, st.State)

	require.NoError(t, b.SetStateReceived(ctx, sig))
	st, err = b.GetState(ctx, sig.UUID)
	require.NoError(t, err)
	assert.Equal(t, StateReceived, st.State)

	require.NoError(t, b.SetStateStarted(ctx, sig))
	st, _ = b.GetState(ctx, sig.UUID)
	assert.Equal(t, StateStarted, st.State)

	require.NoError(t, b.SetStateSuccess(ctx, sig, []*TaskResult{{Value: 42, Type: "int"}}))
	st, err = b.GetState(ctx, sig.UUID)
	require.NoError(t, err)
	assert.True(t, st.IsSuccess())

	// 失败态：错误串随状态往返
	sigF := &Signature{UUID: "task_fail", Name: "echo"}
	require.NoError(t, b.SetStateFailure(ctx, sigF, "boom: divide"))
	st, err = b.GetState(ctx, sigF.UUID)
	require.NoError(t, err)
	assert.True(t, st.IsFailure())
	assert.Equal(t, "boom: divide", st.Error)

	// PURGE 后状态消失（redis.Nil 错误）
	require.NoError(t, b.PurgeState(ctx, sigF.UUID))
	_, err = b.GetState(ctx, sigF.UUID)
	assert.ErrorIs(t, err, redis.Nil)
}

func TestBackendStateExpiry(t *testing.T) {
	ctx := context.Background()
	s := miniredisForTest(t)
	b := NewRedisBackendWithClient(&Config{DefaultQueue: "q", ResultsExpireIn: 2}, s.client)
	sig := &Signature{UUID: "task_exp", Name: "echo"}

	require.NoError(t, b.SetStatePending(ctx, sig))
	_, err := b.GetState(ctx, sig.UUID)
	require.NoError(t, err)

	// 快进越过 TTL：状态过期消失
	s.m.FastForward(3 * time.Second)
	_, err = b.GetState(ctx, sig.UUID)
	assert.ErrorIs(t, err, redis.Nil, "越过 ResultsExpireIn 后状态应过期")
}

func TestBackendGroup(t *testing.T) {
	ctx := context.Background()
	rdb := testutil.Miniredis(t)
	b := NewRedisBackendWithClient(&Config{DefaultQueue: "q"}, rdb)

	group := "group_1"
	require.NoError(t, b.InitGroup(ctx, group, []string{"task_g1", "task_g2"}))

	// 一个 PENDING（存在状态记录但未完成）+ 一个 SUCCESS → 未完成
	require.NoError(t, b.SetStatePending(ctx, &Signature{UUID: "task_g1", Name: "echo"}))
	require.NoError(t, b.SetStateSuccess(ctx, &Signature{UUID: "task_g2", Name: "echo"}, nil))
	done, err := b.GroupCompleted(ctx, group, 2)
	require.NoError(t, err)
	assert.False(t, done)

	// 全部 SUCCESS → 完成；GroupTaskStates 返回全部状态
	require.NoError(t, b.SetStateSuccess(ctx, &Signature{UUID: "task_g1", Name: "echo"}, nil))
	done, err = b.GroupCompleted(ctx, group, 2)
	require.NoError(t, err)
	assert.True(t, done)
	states, err := b.GroupTaskStates(ctx, group, 2)
	require.NoError(t, err)
	require.Len(t, states, 2)

	// 组元数据清除后查询报错
	require.NoError(t, b.PurgeGroupMeta(ctx, group))
	_, err = b.GroupCompleted(ctx, group, 2)
	assert.Error(t, err)
}

func TestNewGoRedisClient(t *testing.T) {
	assert.Nil(t, NewGoRedisClient(&Config{}, nil, 0), "空地址返回 nil，调用方视为非法输入")

	// user:password@host 形式的认证解析（单地址构造的是 *redis.Client）
	single := NewGoRedisClient(&Config{}, []string{"user:pass@127.0.0.1:1"}, 3)
	require.NotNil(t, single)
	client, ok := single.(*redis.Client)
	require.True(t, ok, "单地址应构造 *redis.Client")
	opts := client.Options()
	assert.Equal(t, "user", opts.Username)
	assert.Equal(t, "pass", opts.Password)
	assert.Equal(t, 3, opts.DB)
	_ = single.Close()
}
