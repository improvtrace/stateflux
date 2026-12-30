package states

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bwmarrin/snowflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"

	"github.com/improvtrace/stateflux/internal/testutil"
	"github.com/improvtrace/stateflux/states/ent"
)

// newSQLiteRepo 打开内存 SQLite、按 ent schema 建表并返回 repo 与 ent client
// （client 供测试直接操作 updated_at 等建表字段，生产路径不暴露）。
func newSQLiteRepo(t *testing.T) (TaskPersistentRepo, *ent.Client) {
	t.Helper()
	db := testutil.SQLite(t)
	client := ent.NewClient(ent.Driver(entsql.OpenDB(dialect.SQLite, db)))
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Schema.Create(context.Background()); err != nil {
		t.Fatalf("建表失败: %v", err)
	}
	return NewTaskPersistentRepoWithDialect(dialect.SQLite, client), client
}

// seedSnowflake 是测试的雪花节点（独占节点号，避免与其他构造冲突）。
var seedSnowflake, _ = snowflake.NewNode(7)

// row 构造一行 pending 任务（默认值 + 调用方修改）。
func row(resource string, key string) *TaskPersistent {
	r := &TaskPersistent{
		Resource:       resource,
		TimeoutMs:      time.Minute.Milliseconds(),
		MaxAttempts:    3,
		IdempotencyKey: key,
	}
	r.Id = seedSnowflake.Generate().Int64()
	return r
}

func TestRepoCreateAndGet(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	created, err := repo.Create(ctx, row("echo", "k-1"))
	require.NoError(t, err)
	assert.Equal(t, TaskPhasePending, created.Phase, "落表恒为 pending")
	assert.Equal(t, TaskOutcomeUnset, created.Outcome)

	got, err := repo.Get(ctx, created.Id)
	require.NoError(t, err)
	assert.Equal(t, "echo", got.Resource)
	assert.Equal(t, "k-1", got.IdempotencyKey)

	// 不存在的行：ErrTaskNotFound
	_, err = repo.Get(ctx, created.Id+12345)
	assert.True(t, errors.Is(err, ErrTaskNotFound), "got %v", err)
}

func TestRepoCreateIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	first, err := repo.Create(ctx, row("echo", "dup"))
	require.NoError(t, err)

	// 同幂等键再落表：不报错，返回已存在的行（新 ID 不生效）
	again := row("echo", "dup")
	second, err := repo.Create(ctx, again)
	require.NoError(t, err)
	assert.Equal(t, first.Id, second.Id)

	// 同一幂等键被另一资源占用：接口约定按「已存在」返回既有行，行为一致
	dup2 := row("other", "dup")
	dup2.Id = seedSnowflake.Generate().Int64()
	got, err := repo.Create(ctx, dup2)
	require.NoError(t, err)
	assert.Equal(t, first.Id, got.Id)
}

func TestRepoClaimPending(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	// 两个资源各三行，交错创建时间验证排序
	ids := make([]int64, 0, 6)
	for i, res := range []string{"a", "b", "a", "b", "a", "b"} {
		r := row(res, "")
		r.Id = int64(1000 + i) // 手工 ID 使行可追踪
		r.CreatedAt = time.Unix(1700000000+int64(i), 0)
		r.UpdatedAt = r.CreatedAt
		_, err := repo.Create(ctx, r)
		require.NoError(t, err)
		ids = append(ids, r.Id)
	}

	// 认领资源 a 的 2 行：按 created_at 升序
	claimed, err := repo.ClaimPending(ctx, &TaskPersistentClaim{Resources: []string{"a"}, Batch: 2, Node: "node-1"})
	require.NoError(t, err)
	require.Len(t, claimed, 2)
	assert.Equal(t, ids[0], claimed[0].Id)
	assert.Equal(t, ids[2], claimed[1].Id)
	for _, c := range claimed {
		assert.Equal(t, TaskPhaseDispatching, c.Phase)
		assert.Equal(t, "node-1", c.ClaimedNode)
	}

	// 认领过的行不再出现：资源 a 只剩第三行（ids[4]）
	again, err := repo.ClaimPending(ctx, &TaskPersistentClaim{Resources: []string{"a"}, Batch: 5, Node: "node-1"})
	require.NoError(t, err)
	require.Len(t, again, 1)
	assert.Equal(t, ids[4], again[0].Id)

	// 无资源过滤：只认领剩余 pending（资源 b 的 3 行），同样按时间序
	rest, err := repo.ClaimPending(ctx, &TaskPersistentClaim{Batch: 100, Node: "node-2"})
	require.NoError(t, err)
	require.Len(t, rest, 3)
	assert.Equal(t, ids[1], rest[0].Id)
	assert.Equal(t, "node-2", rest[0].ClaimedNode)

	// Batch<=0：空集不报错
	none, err := repo.ClaimPending(ctx, &TaskPersistentClaim{Batch: 0})
	require.NoError(t, err)
	assert.Empty(t, none)
}

func TestRepoClaimAndPhaseTransitions(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	r, err := repo.Create(ctx, row("echo", ""))
	require.NoError(t, err)

	// Claim：pending → dispatching，写认领节点并递增执行版本；只有 pending 可认领
	claimedVersion, ok, err := repo.Claim(ctx, r.Id, "node-9")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, int64(1), claimedVersion, "首次认领后执行版本为 1")

	_, ok, err = repo.Claim(ctx, r.Id, "node-9")
	require.NoError(t, err)
	assert.False(t, ok, "已越过 pending 的行不可重复认领")

	// MarkDispatched：dispatching → dispatched
	require.NoError(t, repo.MarkDispatched(ctx, []int64{r.Id}))
	got, err := repo.Get(ctx, r.Id)
	require.NoError(t, err)
	assert.Equal(t, TaskPhaseDispatched, got.Phase)

	// MarkTerminal：按当前执行版本把 dispatching/dispatched 行落终态（succeeded，
	// 带终态时间）；版本不匹配（迟到的旧执行）被拒绝
	applied, err := repo.MarkTerminal(ctx, r.Id, TaskOutcomeSucceeded, "", claimedVersion+1)
	require.NoError(t, err)
	assert.False(t, applied, "版本不匹配的终态写入被拒绝")
	applied, err = repo.MarkTerminal(ctx, r.Id, TaskOutcomeSucceeded, "", claimedVersion)
	require.NoError(t, err)
	assert.True(t, applied)
	got, err = repo.Get(ctx, r.Id)
	require.NoError(t, err)
	assert.Equal(t, TaskPhaseTerminal, got.Phase)
	assert.Equal(t, TaskOutcomeSucceeded, got.Outcome)
	assert.NotNil(t, got.FinishedAt)

	// 终态行不再迁移：Claim false；阶段/版本条件让重复回调幂等落空（不报错）
	_, ok, err = repo.Claim(ctx, r.Id, "node-9")
	require.NoError(t, err)
	assert.False(t, ok)
	assert.NoError(t, repo.MarkDispatched(ctx, []int64{r.Id}))
	applied, err = repo.MarkTerminal(ctx, r.Id, TaskOutcomeFailed, "x", claimedVersion)
	require.NoError(t, err)
	assert.False(t, applied, "终态不被覆盖")
	got, err = repo.Get(ctx, r.Id)
	require.NoError(t, err)
	assert.Equal(t, TaskOutcomeSucceeded, got.Outcome, "终态不被覆盖")
}

func TestRepoRequeue(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	r, err := repo.Create(ctx, row("echo", ""))
	require.NoError(t, err)
	version, claimed, err := repo.Claim(ctx, r.Id, "node-1")
	require.NoError(t, err)
	assert.True(t, claimed)
	require.NoError(t, repo.MarkDispatched(ctx, []int64{r.Id}))

	// Requeue：按版本把 dispatching/dispatched 行退回 pending（claimed_node
	// 保留，供诊断追溯）；版本不匹配（已被下一任认领）忽略
	require.NoError(t, repo.Requeue(ctx, r.Id, version+1))
	got, err := repo.Get(ctx, r.Id)
	require.NoError(t, err)
	assert.Equal(t, TaskPhaseDispatched, got.Phase, "版本不匹配的重派被拒绝")
	require.NoError(t, repo.Requeue(ctx, r.Id, version))
	got, err = repo.Get(ctx, r.Id)
	require.NoError(t, err)
	assert.Equal(t, TaskPhasePending, got.Phase)
	assert.Equal(t, "node-1", got.ClaimedNode)

	// 终态行不回退：重新认领（版本递增）→ 落终态 → 旧版本 Requeue 幂等忽略
	version, claimed, err = repo.Claim(ctx, r.Id, "node-2")
	require.NoError(t, err)
	assert.True(t, claimed)
	assert.Equal(t, int64(2), version, "重派后再认领版本递增")
	applied, err := repo.MarkTerminal(ctx, r.Id, TaskOutcomeFailed, "boom", version)
	require.NoError(t, err)
	assert.True(t, applied)
	assert.NoError(t, repo.Requeue(ctx, r.Id, version-1))
	got, err = repo.Get(ctx, r.Id)
	require.NoError(t, err)
	assert.Equal(t, TaskPhaseTerminal, got.Phase)
	assert.Equal(t, TaskOutcomeFailed, got.Outcome)
}

// TestRepoLogsSkippedTransitions 断言阶段不匹配的迁移被幂等忽略并留 debug
// 日志：pending 行不接受终态 / 重派 / 发布确认，终态行不接受重复的终态回写。
// 至少一次投递下重复或迟到的回写会走到这里，日志是排查重复执行的线索。
func TestRepoLogsSkippedTransitions(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	r, err := repo.Create(ctx, row("echo", ""))
	require.NoError(t, err)

	applied, err := repo.MarkTerminal(ctx, r.Id, TaskOutcomeSucceeded, "", 0)
	require.NoError(t, err)
	assert.False(t, applied)
	require.NoError(t, repo.Requeue(ctx, r.Id, 0))
	require.NoError(t, repo.MarkDispatched(ctx, []int64{r.Id}))
	got, err := repo.Get(ctx, r.Id)
	require.NoError(t, err)
	assert.Equal(t, TaskPhasePending, got.Phase, "pending 行不因阶段不匹配的迁移而改变")
	assert.Equal(t, TaskOutcomeUnset, got.Outcome)

	_, claimed, err := repo.Claim(ctx, r.Id, "node-1")
	require.NoError(t, err)
	require.True(t, claimed)
	applied, err = repo.MarkTerminal(ctx, r.Id, TaskOutcomeSucceeded, "", 1)
	require.NoError(t, err)
	assert.True(t, applied)
	applied, err = repo.MarkTerminal(ctx, r.Id, TaskOutcomeSucceeded, "", 1) // 重复回写
	require.NoError(t, err)
	assert.False(t, applied)

	for _, op := range []string{"mark_terminal", "requeue", "mark_dispatched"} {
		assert.Contains(t, logs.String(), `msg="states: phase transition skipped" operation=`+op,
			"操作 %s 被跳过时应留痕", op)
	}
	assert.Contains(t, logs.String(), "task_id="+fmt.Sprint(r.Id))
	assert.Equal(t, 2, strings.Count(logs.String(), "operation=mark_terminal"), "重复回写同样留痕")
}

// TestPhaseOutcomeString 断言日志与观测标签使用的可读名。
func TestPhaseOutcomeString(t *testing.T) {
	assert.Equal(t, "pending", TaskPhasePending.String())
	assert.Equal(t, "dispatching", TaskPhaseDispatching.String())
	assert.Equal(t, "dispatched", TaskPhaseDispatched.String())
	assert.Equal(t, "terminal", TaskPhaseTerminal.String())
	assert.Equal(t, "unknown", TaskPhase(9).String())

	assert.Equal(t, "unset", TaskOutcomeUnset.String())
	assert.Equal(t, "succeeded", TaskOutcomeSucceeded.String())
	assert.Equal(t, "failed", TaskOutcomeFailed.String())
	assert.Equal(t, "dead", TaskOutcomeDead.String())
}

// TestRepoCreateIDConflictDistinctKey 断言 ID 冲突而幂等键不同不算幂等命中：
// 按新键回查不到行，错误上抛，而不是静默返回别人的行。
func TestRepoCreateIDConflictDistinctKey(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	first, err := repo.Create(ctx, row("echo", "k-1"))
	require.NoError(t, err)
	again := row("echo", "k-2")
	again.Id = first.Id
	_, err = repo.Create(ctx, again)
	assert.ErrorIs(t, err, ErrTaskNotFound)
}

func TestRepoInflight(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	// pending 与 terminal 不在途；dispatching/dispatched 在途
	r1, err := repo.Create(ctx, row("echo", ""))
	require.NoError(t, err)
	_, claimed, err := repo.Claim(ctx, r1.Id, "node-1")
	require.NoError(t, err)
	assert.True(t, claimed)

	r2, err := repo.Create(ctx, row("echo", ""))
	require.NoError(t, err)
	_, claimed, err = repo.Claim(ctx, r2.Id, "node-1")
	require.NoError(t, err)
	assert.True(t, claimed)
	require.NoError(t, repo.MarkDispatched(ctx, []int64{r2.Id}))

	r3, err := repo.Create(ctx, row("echo", ""))
	require.NoError(t, err) // pending：不认领，不在途
	assert.Equal(t, TaskPhasePending, r3.Phase)

	// olderThan=未来 → 全部在途行
	inflight, err := repo.Inflight(ctx, time.Now().Add(time.Hour), 100)
	require.NoError(t, err)
	ids := []int64{}
	for _, f := range inflight {
		ids = append(ids, f.Id)
	}
	assert.ElementsMatch(t, []int64{r1.Id, r2.Id}, ids, "pending 行不在途")

	// limit 截断
	limited, err := repo.Inflight(ctx, time.Now().Add(time.Hour), 1)
	require.NoError(t, err)
	assert.Len(t, limited, 1)
}

func TestRepoInflightOrder(t *testing.T) {
	ctx := context.Background()
	repo, _ := newSQLiteRepo(t)

	var ids []int64
	for i := 0; i < 3; i++ {
		r := row("echo", "")
		r.Id = int64(2000 + i)
		r.CreatedAt = time.Unix(1700000100+int64(i), 0)
		r.UpdatedAt = r.CreatedAt
		_, err := repo.Create(ctx, r)
		require.NoError(t, err)
		_, ok, err := repo.Claim(ctx, r.Id, "node-1")
		require.NoError(t, err)
		assert.True(t, ok)
		ids = append(ids, r.Id)
	}
	inflight, err := repo.Inflight(ctx, time.Now().Add(time.Hour), 100)
	require.NoError(t, err)
	got := []int64{}
	for _, f := range inflight {
		got = append(got, f.Id)
	}
	assert.Equal(t, ids, got, "按 updated_at 升序返回")
}
