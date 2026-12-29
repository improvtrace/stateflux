package verify

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const adminDSN = "postgres://postgres:secret@127.0.0.1:5432/postgres?sslmode=disable"

func TestScratchDSN(t *testing.T) {
	dsn, err := ScratchDSN(adminDSN, "stateflux_verify_123")
	require.NoError(t, err)
	assert.Equal(t, "postgres://postgres:secret@127.0.0.1:5432/stateflux_verify_123?sslmode=disable", dsn,
		"只换库名：账号、主机与参数保持不变")

	dsn, err = ScratchDSN("postgres://u:p%40ss@db.internal:5432/%73tateflux", "x")
	require.NoError(t, err)
	assert.Equal(t, "postgres://u:p%40ss@db.internal:5432/x", dsn, "原库路径带转义时整个替换")

	_, err = ScratchDSN(adminDSN, "")
	assert.Error(t, err, "库名必填")
	_, err = ScratchDSN("://bad", "x")
	assert.Error(t, err)
}

func TestWithPassword(t *testing.T) {
	dsn, err := WithPassword(adminDSN, "wrong-password")
	require.NoError(t, err)
	assert.Equal(t, "postgres://postgres:wrong-password@127.0.0.1:5432/postgres?sslmode=disable", dsn)

	dsn, err = WithPassword("postgres://127.0.0.1:5432/postgres", "x")
	require.NoError(t, err)
	assert.Equal(t, "postgres://127.0.0.1:5432/postgres", dsn, "不带账号的 DSN 原样返回")
}

func TestFreePort(t *testing.T) {
	port, err := FreePort()
	require.NoError(t, err)
	assert.Greater(t, port, 0)
	assert.Less(t, port, 65536)
}
