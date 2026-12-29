//go:build integration

// Command verify 是调度框架的运行态验证：构建带 integration 标签的
// stateflux，在本地 PostgreSQL / Redis 上运行 tasks/example 的特性测试任务，
// 按指标、日志与表行断言各调度特性生效，并承接迁移的检查。特性的验证以真实
// 运行的表现为准则，不走 go test。由 make verify 运行（约 3 分钟，需先
// make deps）。
//
// 验证器带 integration 构建标签编译，以导入特性测试任务的定义：期望值从任务
// 定义推导，启用 / 定时的数量不写死。纯逻辑（指标解析、期望求值、日志扫描）
// 在 internal/verify，不带标签，单测随 make test 运行。
//
// 全程使用独立资源——临时目录、一次性数据库、独立 Redis db、空闲端口上的
// 指标端点、临时 socket——不影响同机的其他实例；成败都清理（--keep 保留
// 现场）。退出码：0 全部通过，1 有检查未通过，2 环境或准备阶段出错。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/improvtrace/stateflux/internal/verify"
)

const (
	exitChecksFailed = 1
	exitEnvironment  = 2

	// defaultPGDSN 是 scripts/maintain.sh 部署的 PostgreSQL 的维护库（账号须
	// 有 CREATEDB）。
	defaultPGDSN = "postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"
)

var errChecksFailed = errors.New("verify: some checks failed")

// options 是验证运行的参数。
type options struct {
	pgDSN   string // PostgreSQL 维护库 DSN
	redis   string // Redis 地址
	redisDB int    // 验证专用的 Redis db：运行前为空则结束后清空
	ticks   int    // 等待的整分边界数（每分钟任务的 tick 数）
	keep    bool   // 保留现场
}

func main() {
	var opts options
	flag.StringVar(&opts.pgDSN, "pg-dsn", defaultPGDSN, "maintenance database of the local PostgreSQL (the role needs CREATEDB)")
	flag.StringVar(&opts.redis, "redis", "127.0.0.1:6379", "Redis address")
	flag.IntVar(&opts.redisDB, "redis-db", 15, "Redis database reserved for this run (flushed afterwards if it was empty)")
	flag.IntVar(&opts.ticks, "ticks", 3, "minute boundaries to wait for")
	flag.BoolVar(&opts.keep, "keep", false, "keep the scratch database, temp dir and Redis db for inspection")
	flag.Parse()
	if opts.ticks < 2 {
		fmt.Fprintln(os.Stderr, "verify: --ticks must be >= 2 (idempotency needs a second tick to be observable)")
		os.Exit(exitEnvironment)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, opts); err != nil {
		if errors.Is(err, errChecksFailed) {
			os.Exit(exitChecksFailed)
		}
		fmt.Fprintln(os.Stderr, "verify:", err)
		os.Exit(exitEnvironment)
	}
}

// run 是验证的主流程：准备环境 → 迁移检查 → 运行特性测试任务 → 按指标、
// 日志与表行断言。环境或运行阶段出错直接返回（退出码 2），检查未通过记为
// 失败项，最后汇总。
func run(ctx context.Context, opts options) error {
	fmt.Println("verify: building binaries and checking dependencies")
	env, err := prepare(ctx, opts)
	if err != nil {
		return err
	}
	defer env.close()
	fmt.Printf("verify: scratch database %s, redis db %d, work dir %s\n", env.scratch, opts.redisDB, env.dir)

	rep := &reporter{}
	if err := checkMigrations(ctx, env, rep); err != nil {
		return err
	}
	artifacts, err := exercise(ctx, env, rep)
	if err != nil {
		return err
	}
	checkRuntime(env, artifacts, rep)

	if rep.failed > 0 {
		fmt.Printf("\nverify: FAILED — %d of %d checks failed\n", rep.failed, rep.passed+rep.failed)
		return errChecksFailed
	}
	fmt.Printf("\nverify: PASSED — %d checks\n", rep.passed)
	return nil
}

// reporter 逐项打印检查结果并计数。
type reporter struct {
	passed, failed int
}

func (r *reporter) add(result verify.Result) {
	if result.OK {
		r.passed++
		fmt.Printf("  PASS  %s\n", result.Name)
		return
	}
	r.failed++
	fmt.Printf("  FAIL  %s: %s\n", result.Name, result.Detail)
}

// check 把一个布尔断言记为一项结果。
func (r *reporter) check(ok bool, name, format string, args ...any) {
	if ok {
		r.add(verify.Result{Name: name, OK: true})
		return
	}
	r.add(verify.Result{Name: name, Detail: fmt.Sprintf(format, args...)})
}
