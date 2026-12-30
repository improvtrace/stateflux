//go:build integration

package main

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	schedule "github.com/improvtrace/stateflux"
	"github.com/improvtrace/stateflux/internal/verify"
	"github.com/improvtrace/stateflux/migrations"
	"github.com/improvtrace/stateflux/states"
	"github.com/improvtrace/stateflux/tasks/example/cronbatch"
	"github.com/improvtrace/stateflux/tasks/example/cronstateless"
	"github.com/improvtrace/stateflux/tasks/example/disabled"
	"github.com/improvtrace/stateflux/tasks/example/forward"
	"github.com/improvtrace/stateflux/tasks/example/idempotency"
	"github.com/improvtrace/stateflux/tasks/example/routing"
	"github.com/improvtrace/stateflux/tasks/persistents"
	"github.com/improvtrace/stateflux/tasks/sayhello"
	"github.com/improvtrace/stateflux/telemetry"
)

// expectations 是特性测试任务与在库演示任务的运行态期望。PerTick 取任务定义
// 的批规模；「只在首个 tick 执行」「禁用」「不落表」是各任务自己的语义，在此
// 显式给出——验证器是独立于任务实现的对照，不读任务的内部逻辑。
func expectations() []verify.TaskExpectation {
	return []verify.TaskExpectation{
		{Resource: cronbatch.Resource, PerTick: cronbatch.Spec().FactoryBatch},
		{Resource: cronstateless.Resource, PerTick: 1, NoRows: true},
		{Resource: disabled.Resource, Disabled: true},
		{Resource: idempotency.Resource, PerTick: idempotency.Spec().FactoryBatch, Once: true},
		{Resource: routing.Resource, PerTick: routing.Spec().FactoryBatch},
		{Resource: forward.Resource, PerTick: forward.Spec().FactoryBatch},
		{Resource: sayhello.Resource, PerTick: 1, NoRows: true},
	}
}

// byResource 在期望表里找指定资源的期望。
func byResource(resource string) verify.TaskExpectation {
	for _, e := range expectations() {
		if e.Resource == resource {
			return e
		}
	}
	return verify.TaskExpectation{Resource: resource}
}

// checkMigrations 承接迁移的检查（经 datamigrate 命令行 + 维护库 SQL）：
// 不存在的库上 dry-run 报错且不建库；错误凭据不被吞掉、不建库；新库应用全部
// 迁移并建表；重复执行无动作。验证库建不起来时无法继续后续检查，返回错误。
func checkMigrations(ctx context.Context, e *env, rep *reporter) error {
	migrate := func(dsn string, dryRun bool) (string, error) {
		args := []string{"--pg-dsn", dsn}
		if dryRun {
			args = append(args, "--dry-run")
		}
		return runCommand(ctx, e.root, e.bin.datamigrate, args...)
	}

	_, err := migrate(e.scratchDSN, true)
	exists, qerr := databaseExists(ctx, e.admin, e.scratch)
	if qerr != nil {
		return qerr
	}
	rep.check(err != nil && strings.Contains(err.Error(), "does not exist") &&
		strings.Contains(err.Error(), "Migrate creates it") && !exists,
		"datamigrate --dry-run on a missing database errors and creates nothing",
		"err=%v, database exists=%v", err, exists)

	wrongAdmin, _ := verify.WithPassword(e.opts.pgDSN, "wrong-password")
	wrongName := e.scratch + "_auth"
	wrongDSN, _ := verify.ScratchDSN(wrongAdmin, wrongName)
	_, err = migrate(wrongDSN, false)
	exists, qerr = databaseExists(ctx, e.admin, wrongName)
	if qerr != nil {
		return qerr
	}
	rep.check(err != nil && strings.Contains(err.Error(), "password authentication failed") && !exists,
		"datamigrate keeps authentication errors and creates nothing",
		"err=%v, database exists=%v", err, exists)

	want, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		return err
	}
	stdout, err := migrate(e.scratchDSN, false)
	if err != nil {
		return fmt.Errorf("migrate scratch database: %w", err)
	}
	rep.check(strings.Contains(stdout, fmt.Sprintf("applied %d migration(s)", len(want))),
		"datamigrate applies all migrations to a fresh database",
		"want %d applied, output: %q", len(want), strings.TrimSpace(stdout))
	table, terr := tableExists(ctx, e.scratchDSN, "public.task_persistents")
	rep.check(terr == nil && table, "migrated database has task_persistents", "exists=%v, err=%v", table, terr)

	stdout, err = migrate(e.scratchDSN, false)
	rep.check(err == nil && strings.Contains(stdout, "no pending migrations"),
		"datamigrate is idempotent", "output: %q, err=%v", strings.TrimSpace(stdout), err)
	return nil
}

// tableExists 判断库里的表是否存在（information_schema 只看得到当前库，
// 因此直连目标库）。
func tableExists(ctx context.Context, dsn, table string) (bool, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return false, err
	}
	defer func() { _ = db.Close() }()
	var exists bool
	err = db.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, table).Scan(&exists)
	return exists, err
}

// checkRuntime 按三方面断言一次运行：指标（期望表 + 转发链路的消费侧）、
// 日志（停机前无告警；注册与 worker 数与任务清单一致；新增埋点确实出现）、
// 表行（终态、行数、哈希桶、转发的幂等键）。
func checkRuntime(e *env, a *artifacts, rep *reporter) {
	m, exp := a.metrics, expectations()
	for _, result := range verify.Evaluate(m, exp, e.opts.ticks) {
		rep.add(result)
	}
	ticksOf := func(resource string) float64 {
		return m.Sum(telemetry.CronTicksTotal, map[string]string{telemetry.LabelResource: resource})
	}

	// 转发链路：forward 每个 tick 提交一条待持久化签名，各产生一个由 leader
	// 上 persistents 消费的 persistent_forward 任务
	forwarded := m.Sum(telemetry.TaskExecutionsTotal, map[string]string{
		telemetry.LabelResource: persistents.Resource, telemetry.LabelResult: "succeeded"})
	rep.check(forwarded == ticksOf(forward.Resource),
		"persistent_forward consumed once per forwarded signature",
		"executed %.0f times, forward ticked %.0f times", forwarded, ticksOf(forward.Resource))

	checkLogs(e, a, rep)
	checkRows(e, rep, ticksOf)
}

// checkLogs 断言日志：运行期间无 WARN / ERROR；cron 条目数与 worker 数与
// 任务清单（启用 / 定时的定义）一致；路由依据、幂等复用、禁用清单三处调试
// 埋点在运行中确实出现。
func checkLogs(e *env, a *artifacts, rep *reporter) {
	logs := a.logs
	if issues := verify.PreShutdownIssues(logs); len(issues) > 0 {
		rep.check(false, "no WARN/ERROR while running", "%d lines, first: %s (%s)",
			len(issues), verify.Describe(issues[:1]), describeFields(issues[0]))
	} else {
		rep.add(verify.Result{Name: "no WARN/ERROR while running", OK: true})
	}
	if a.skipped > 0 {
		fmt.Printf("  note  %d non-JSON log lines ignored\n", a.skipped)
	}

	enabled, timed := 0, 0
	for _, spec := range schedule.NewSpecs(nil) { // nil 转发器：只读定义
		if !spec.Enabled {
			continue
		}
		enabled++
		if spec.Cron != "" {
			timed++
		}
	}
	rep.check(verify.Count(logs, "schedule: cron task registered", nil) == timed,
		"cron entries registered match timed tasks", "want %d", timed)
	rep.check(verify.Count(logs, "schedule: worker launched", nil) == enabled,
		"workers launched match enabled tasks", "want %d", enabled)

	routingExp, idemExp := byResource(routing.Resource), byResource(idempotency.Resource)
	// routing 每行发布时路由一次：带依据与哈希键的路由日志至少出现行数那么多次。
	// 依据不写死——cron 生成的行在认领时写入 claimed_node，选点依据是 claimed
	// （D17：claimed 节点优先于哈希）；哈希键则始终给出（桶号），分布打印供诊断。
	reasons := map[string]int{}
	routingWant := routingExp.PerTick * ticksOfLog(a, routing.Resource)
	routingLogged := verify.Count(logs, "dispatch: routing key attached", func(l verify.LogEntry) bool {
		if l.Str("resource") != routing.Resource {
			return false
		}
		reasons[l.Str("reason")]++
		return l.Str("reason") != "" && l.Str("hash_key") != ""
	})
	fmt.Printf("  note  routing decisions for %s: %s\n", routing.Resource, countBy(reasons))
	rep.check(routingLogged >= routingWant,
		"routing log carries selection reason and hash key",
		"logged %d times, want at least %d", routingLogged, routingWant)

	// 幂等任务首个 tick 落表、之后每个 tick 都命中已有行：复用日志 ≥ 批规模 × (tick 数 - 1)
	dupWant := idemExp.PerTick * (e.opts.ticks - 1)
	dupLogged := verify.Count(logs, "schedule: duplicate batch item reuses persisted row", func(l verify.LogEntry) bool {
		return l.Str("resource") == idempotency.Resource
	})
	rep.check(dupLogged >= dupWant, "idempotency hits are logged",
		"logged %d times, want at least %d (%d tasks × %d repeated ticks)",
		dupLogged, dupWant, idemExp.PerTick, e.opts.ticks-1)

	// 单节点运行即 node-1 = LEADER（mock-dm 的角色表）：每个 tick 都应被处理，
	// 不该出现「非 LEADER 忽略」的事件；角色查不到而丢弃 tick 同样不该出现。
	ignored := verify.Count(logs, "schedule: cron event ignored", nil)
	rep.check(ignored == 0, "leader handles every tick, no cron event ignored",
		"ignored %d times", ignored)
	dropped := verify.Count(logs, "schedule: cron event dropped", nil)
	rep.check(dropped == 0, "no cron event dropped for an unknown role",
		"dropped %d times", dropped)

	line, ok := verify.First(logs, "schedule: disabled tasks registered but not scheduled")
	rep.check(ok && line.InList("resources", disabled.Resource),
		"disabled tasks are listed at startup", "found=%v, line=%v", ok, line.Fields)
}

// countBy 把计数表压成按键排序的 `a=1, b=2`。
func countBy(counts map[string]int) string {
	if len(counts) == 0 {
		return "(none)"
	}
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		if k == "" {
			k = "(missing)"
		}
		parts[i] = fmt.Sprintf("%s=%d", k, counts[k])
	}
	return strings.Join(parts, ", ")
}

// ticksOfLog 从指标里取某资源的 tick 数（日志条数的下限按它折算）。
func ticksOfLog(a *artifacts, resource string) int {
	return int(a.metrics.Sum(telemetry.CronTicksTotal, map[string]string{telemetry.LabelResource: resource}))
}

// describeFields 把一条日志的字段压成 k=v 串，用于失败信息。
func describeFields(entry verify.LogEntry) string {
	parts := make([]string, 0, len(entry.Fields))
	for k, v := range entry.Fields {
		if k == "time" {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s=%v", k, v))
	}
	return strings.Join(parts, " ")
}

// checkRows 断言停机后验证库里的表行：全部终态且成功；各资源的行数与期望
// 一致（直发与禁用任务没有行）；routing 的哈希桶与载荷一致且互不相同；
// forward 的行由转发侧落表，幂等键为表行协议 task_{id}。
func checkRows(e *env, rep *reporter, ticksOf func(string) float64) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", e.scratchDSN)
	if err != nil {
		rep.check(false, "task rows", "open scratch database: %v", err)
		return
	}
	defer func() { _ = db.Close() }()

	var notDone int
	err = db.QueryRowContext(ctx,
		`SELECT count(*) FROM task_persistents WHERE phase <> $1 OR outcome <> $2`,
		int8(states.TaskPhaseTerminal), int8(states.TaskOutcomeSucceeded)).Scan(&notDone)
	rep.check(err == nil && notDone == 0, "all task rows are terminal and succeeded",
		"%d rows not terminal/succeeded, err=%v", notDone, err)

	for _, x := range expectations() {
		var n int
		err := db.QueryRowContext(ctx,
			`SELECT count(*) FROM task_persistents WHERE resource = $1`, x.Resource).Scan(&n)
		want := x.Rows(ticksOf(x.Resource))
		rep.check(err == nil && n == want, "task rows of "+x.Resource,
			"got %d, want %d, err=%v", n, want, err)
	}

	var mismatched, distinct int
	err = db.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE hash_bucket <> (payload->>'bucket')::int),
		count(DISTINCT hash_bucket) FROM task_persistents WHERE resource = $1`, routing.Resource).Scan(&mismatched, &distinct)
	rep.check(err == nil && mismatched == 0 && distinct == routing.Spec().FactoryBatch,
		"routing rows carry distinct hash buckets",
		"%d mismatched, %d distinct (want %d), err=%v",
		mismatched, distinct, routing.Spec().FactoryBatch, err)

	var badKeys int
	err = db.QueryRowContext(ctx, `SELECT count(*) FROM task_persistents
		WHERE resource = $1 AND idempotency_key <> 'task_' || id::text`, forward.Resource).Scan(&badKeys)
	rep.check(err == nil && badKeys == 0, "forward rows are keyed task_<id> by the forwarding side",
		"%d bad keys, err=%v", badKeys, err)
}
