//go:build integration

package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	pq "github.com/lib/pq"
	"github.com/redis/go-redis/v9"

	"github.com/improvtrace/stateflux/internal/verify"
	"github.com/improvtrace/stateflux/telemetry"
)

// binaries 是本次验证用到的三个可执行文件（构建在临时目录，不碰 bin/）。
type binaries struct {
	stateflux   string // 带 integration 标签：注册特性测试任务
	datamigrate string
	mockDm      string
}

// env 是一次验证的独立资源：临时目录、维护库连接、验证库、验证用的 Redis
// db 客户端。
type env struct {
	opts          options
	dir           string // 临时目录：二进制、socket、日志
	root          string // 模块根目录（go build 的工作目录）
	bin           binaries
	admin         *sql.DB               // 维护库连接：建库 / 删库 / 存在性检查
	rdb           redis.UniversalClient // 验证专用 db 的客户端：探活与清空
	redisWasEmpty bool                  // 验证 db 运行前是否为空（是则结束后清空）

	scratch    string // 验证库名
	scratchDSN string
}

// prepare 构建二进制、探活依赖、生成验证库连接串并清理同名残留。任何一步
// 失败都已释放已申请的资源。
func prepare(ctx context.Context, opts options) (*env, error) {
	e := &env{opts: opts}
	ok := false
	defer func() {
		if !ok {
			e.close()
		}
	}()

	var err error
	if e.dir, err = os.MkdirTemp("", "stateflux-verify-"); err != nil {
		return nil, err
	}
	if e.root, err = moduleRoot(ctx); err != nil {
		return nil, err
	}
	if e.bin, err = buildBinaries(ctx, e.root, e.dir); err != nil {
		return nil, err
	}
	if e.admin, err = openAdmin(ctx, opts.pgDSN); err != nil {
		return nil, err
	}
	if e.rdb, e.redisWasEmpty, err = openRedis(ctx, opts); err != nil {
		return nil, err
	}
	e.scratch = fmt.Sprintf("stateflux_verify_%d", os.Getpid())
	if e.scratchDSN, err = verify.ScratchDSN(opts.pgDSN, e.scratch); err != nil {
		return nil, err
	}
	// 上一次被强杀的运行可能留下同名库：先删，保证验证从空库开始
	if err = dropDatabase(ctx, e.admin, e.scratch); err != nil {
		return nil, fmt.Errorf("drop stale scratch database: %w", err)
	}
	ok = true
	return e, nil
}

// close 释放全部资源：验证库、连接、Redis db（运行前为空才清空）、临时目录。
// --keep 保留验证库 / 临时目录 / Redis db 并打印位置。可重复调用，容忍部分
// 初始化的对象。
func (e *env) close() {
	if e.rdb != nil {
		defer func() { _ = e.rdb.Close() }()
	}
	if e.admin != nil {
		defer func() { _ = e.admin.Close() }()
	}
	if e.opts.keep {
		if e.scratch != "" {
			fmt.Printf("verify: keeping scratch database %s, redis db %d and work dir %s\n",
				e.scratch, e.opts.redisDB, e.dir)
		}
		return
	}
	if e.admin != nil && e.scratch != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		if err := dropDatabase(ctx, e.admin, e.scratch); err != nil {
			fmt.Fprintf(os.Stderr, "verify: drop scratch database: %v\n", err)
		}
		cancel()
	}
	if e.rdb != nil && e.redisWasEmpty {
		if err := e.rdb.FlushDB(context.Background()).Err(); err != nil {
			fmt.Fprintf(os.Stderr, "verify: flush redis db %d: %v\n", e.opts.redisDB, err)
		}
	}
	if e.dir != "" {
		if err := os.RemoveAll(e.dir); err != nil {
			fmt.Fprintf(os.Stderr, "verify: remove work dir: %v\n", err)
		}
	}
}

// moduleRoot 返回模块根目录（go build 需要在模块内执行）。
func moduleRoot(ctx context.Context) (string, error) {
	out, err := runCommand(ctx, "", "go", "list", "-m", "-f", "{{.Dir}}")
	if err != nil {
		return "", fmt.Errorf("locate module root: %w", err)
	}
	return strings.TrimSpace(out), nil
}

// buildBinaries 在临时目录构建三个工具：stateflux 带 integration 标签，其余
// 两个与标签无关。
func buildBinaries(ctx context.Context, root, dir string) (binaries, error) {
	var b binaries
	build := func(tag, pkg, out string) (string, error) {
		args := []string{"build"}
		if tag != "" {
			args = append(args, "-tags", tag)
		}
		path := filepath.Join(dir, out)
		args = append(args, "-o", path, "./"+pkg)
		if _, err := runCommand(ctx, root, "go", args...); err != nil {
			return "", fmt.Errorf("go %s: %w", strings.Join(args, " "), err)
		}
		return path, nil
	}
	var err error
	if b.stateflux, err = build("integration", "cmd/stateflux", "stateflux"); err != nil {
		return b, err
	}
	if b.datamigrate, err = build("", "cmd/datamigrate", "datamigrate"); err != nil {
		return b, err
	}
	if b.mockDm, err = build("", "cmd/mock-dm", "mock-dm"); err != nil {
		return b, err
	}
	return b, nil
}

// runCommand 在 dir 下运行命令并返回 stdout；失败时错误带上 stderr 的内容。
func runCommand(ctx context.Context, dir, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		if detail := strings.TrimSpace(stderr.String()); detail != "" {
			err = fmt.Errorf("%w: %s", err, detail)
		}
		return stdout.String(), err
	}
	return stdout.String(), nil
}

// openAdmin 连接维护库并探活；不可达时提示先部署依赖。
func openAdmin(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	ping, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(ping); err != nil {
		_ = db.Close()
		masked, _ := verify.WithPassword(dsn, "xxxx")
		return nil, fmt.Errorf("PostgreSQL unreachable at %s (run `make deps` first): %w", masked, err)
	}
	return db, nil
}

// quietLogger 屏蔽 go-redis 的内部日志：连接池每次拨号失败都打一行重试日志，
// 探活失败时末尾的汇总错误已足够定位。
type quietLogger struct{}

func (quietLogger) Printf(context.Context, string, ...any) {}

// openRedis 连接验证专用的 Redis db 并探活，返回客户端与该 db 是否为空。
func openRedis(ctx context.Context, opts options) (redis.UniversalClient, bool, error) {
	redis.SetLogger(quietLogger{})
	rdb := redis.NewClient(&redis.Options{Addr: opts.redis, DB: opts.redisDB})
	ping, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ping).Err(); err != nil {
		_ = rdb.Close()
		return nil, false, fmt.Errorf("Redis unreachable at %s db %d (run `make deps` first): %w", opts.redis, opts.redisDB, err)
	}
	size, err := rdb.DBSize(ping).Result()
	if err != nil {
		_ = rdb.Close()
		return nil, false, fmt.Errorf("Redis DBSize db %d: %w", opts.redisDB, err)
	}
	return rdb, size == 0, nil
}

// databaseExists 判断库是否存在。
func databaseExists(ctx context.Context, admin *sql.DB, name string) (bool, error) {
	var exists bool
	err := admin.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, name).Scan(&exists)
	return exists, err
}

// dropDatabase 先断开库上的连接再删除（验证库由刚停机的 stateflux 持有过
// 连接，不断开则 DROP 会等待）。不存在时静默成功。
func dropDatabase(ctx context.Context, admin *sql.DB, name string) error {
	_, _ = admin.ExecContext(ctx,
		`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`, name)
	_, err := admin.ExecContext(ctx, `DROP DATABASE IF EXISTS `+pq.QuoteIdentifier(name))
	return err
}

// artifacts 是一次运行留下的可断言材料：停机前的指标抓取与完整日志。
type artifacts struct {
	metrics *verify.Metrics
	logs    []verify.LogEntry
	skipped int // 非 JSON 的日志行数（进程意外写出的纯文本）
	logPath string
}

// exercise 运行特性测试任务：起 dm 桩与 stateflux，等调度器就绪后等到第
// ticks 个整分边界（每分钟的任务因此恰好 tick N 次），抓取指标，优雅停机，
// 读回日志。进程在本函数返回前都已停止。
func exercise(ctx context.Context, e *env, rep *reporter) (*artifacts, error) {
	socket := filepath.Join(e.dir, "dm.sock")
	dm, err := start(ctx, "mock-dm", filepath.Join(e.dir, "mock-dm.log"), e.bin.mockDm,
		"--cluster-address", socket, "--cluster-service-key", "verify-key", "--nodes", "1")
	if err != nil {
		return nil, err
	}
	defer dm.stop()

	port, err := verify.FreePort()
	if err != nil {
		return nil, err
	}
	metricsURL := fmt.Sprintf("http://127.0.0.1:%d/metrics", port)
	sf, err := start(ctx, "stateflux", filepath.Join(e.dir, "stateflux.log"), e.bin.stateflux,
		"--pg-dsn", e.scratchDSN,
		"--redis-addrs", e.opts.redis,
		"--redis-db", strconv.Itoa(e.opts.redisDB),
		"--cluster-address", socket,
		"--cluster-service-key", "verify-key",
		"--telemetry-metrics-listen", fmt.Sprintf("127.0.0.1:%d", port),
		"--log-format", "json",
		"--log-level", "debug",
	)
	if err != nil {
		return nil, err
	}
	defer sf.stop()

	upAt, err := waitSchedulerUp(ctx, metricsURL, sf)
	if err != nil {
		return nil, err
	}
	// 以就绪时刻之后的第一个整分为起点：[就绪, 截止] 内恰好包含 ticks 个边界。
	// 多留 1 秒避免就绪时刻恰好压在边界上时少算一次。
	deadline := upAt.Add(time.Second).Truncate(time.Minute).
		Add(time.Duration(e.opts.ticks)*time.Minute + 5*time.Second)
	fmt.Printf("verify: scheduler up, waiting for %d minute boundaries (until %s)\n",
		e.opts.ticks, deadline.Format("15:04:05"))
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-sf.done:
		return nil, fmt.Errorf("stateflux exited early (%v), see %s", err, sf.logPath)
	case <-time.After(time.Until(deadline)):
	}

	text, err := scrape(ctx, metricsURL)
	if err != nil {
		return nil, fmt.Errorf("scrape metrics: %w", err)
	}
	sf.stop() // 优雅停机：日志里的停机流程与表行的终态回写在这一步完成

	metrics, err := verify.ParseMetrics(text)
	if err != nil {
		return nil, err
	}
	logs, skipped, err := readLogs(sf.logPath)
	if err != nil {
		return nil, err
	}
	return &artifacts{metrics: metrics, logs: logs, skipped: skipped, logPath: sf.logPath}, nil
}

// process 是一个带日志文件与完成信号的子进程。
type process struct {
	name    string
	cmd     *exec.Cmd
	log     *os.File
	logPath string
	done    chan error
	stopped bool
}

// start 启动子进程，stdout / stderr 写入 logPath。
func start(ctx context.Context, name, logPath, bin string, args ...string) (*process, error) {
	log, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		_ = log.Close()
		return nil, fmt.Errorf("start %s: %w", name, err)
	}
	p := &process{name: name, cmd: cmd, log: log, logPath: logPath, done: make(chan error, 1)}
	go func() { p.done <- cmd.Wait() }()
	return p, nil
}

// stop 先发 SIGINT 让进程走优雅停机，超时再强杀；重复调用无效果。
func (p *process) stop() {
	if p.stopped {
		return
	}
	p.stopped = true
	_ = p.cmd.Process.Signal(os.Interrupt)
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		fmt.Fprintf(os.Stderr, "verify: %s did not stop within 30s, killing\n", p.name)
		_ = p.cmd.Process.Kill()
		<-p.done
	}
	_ = p.log.Close()
}

// waitSchedulerUp 轮询指标端点直到进程存活指标为 1（调度器的各循环启动后
// 才记录它），返回就绪时刻；进程提前退出即报错。
func waitSchedulerUp(ctx context.Context, metricsURL string, sf *process) (time.Time, error) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-sf.done:
			return time.Time{}, fmt.Errorf("stateflux exited during startup (%v), see %s", err, sf.logPath)
		default:
		}
		if text, err := scrape(ctx, metricsURL); err == nil {
			if m, err := verify.ParseMetrics(text); err == nil && m.Sum(telemetry.Up, nil) == 1 {
				return time.Now(), nil
			}
		}
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return time.Time{}, fmt.Errorf("scheduler did not come up within 30s, see %s", sf.logPath)
}

// scrape 抓取指标端点的文本。
func scrape(ctx context.Context, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	return string(body), err
}

// readLogs 读回并解析进程的 JSON 日志。
func readLogs(path string) ([]verify.LogEntry, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = f.Close() }()
	return verify.ParseLogs(f)
}
