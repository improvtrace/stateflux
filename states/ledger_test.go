package states

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/improvtrace/stateflux/internal/testutil"
)

func TestLedger(t *testing.T) {
	ctx := context.Background()
	l := NewLedger(testutil.Miniredis(t), "")

	// 无记录 → ErrNotFound
	_, err := l.TaskID(ctx, "task_1")
	assert.ErrorIs(t, err, ErrNotFound)

	// Record / TaskID 往返，重复 Record 覆盖旧值
	require.NoError(t, l.Record(ctx, "task_1", 1))
	require.NoError(t, l.Record(ctx, "task_1", 11))
	id, err := l.TaskID(ctx, "task_1")
	require.NoError(t, err)
	assert.Equal(t, int64(11), id)

	// Delete 清除，变参支持批量
	require.NoError(t, l.Record(ctx, "task_2", 2))
	require.NoError(t, l.Delete(ctx, "task_1", "task_2"))
	_, err = l.TaskID(ctx, "task_1")
	assert.ErrorIs(t, err, ErrNotFound)

	// 空参 Delete 不触达 Redis
	assert.NoError(t, l.Delete(ctx))
}

func TestSignatureUUID(t *testing.T) {
	assert.Equal(t, "task_42", SignatureUUID(42))
}
