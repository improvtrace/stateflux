package queue

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/improvtrace/stateflux/internal/testutil"
)

// testRedis 是需要时间控制（FastForward）的用例用的替身句柄。
type testRedis struct {
	m      *miniredis.Miniredis
	client redis.UniversalClient
}

func miniredisForTest(t *testing.T) *testRedis {
	t.Helper()
	s, rdb := testutil.MiniredisServer(t)
	return &testRedis{m: s, client: rdb}
}
