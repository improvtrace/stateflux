// Package testutil 是进程内的测试依赖替身：miniredis（Redis 替身，队列/账本
// /锁的单元测试）与 SQLite 内存库（PostgreSQL 替身，states 的单元测试）。
// 全部零外部进程、零 Docker，go test 直接可用。
package testutil

import (
	"database/sql"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	_ "modernc.org/sqlite" // database/sql 驱动，注册名 "sqlite"
)

// Miniredis 启动一个进程内 Redis 替身并返回客户端，测试结束自动关闭。每个
// 调用独占一个实例，用例之间互不串扰。
func Miniredis(t *testing.T) redis.UniversalClient {
	t.Helper()
	_, rdb := MiniredisServer(t)
	return rdb
}

// MiniredisServer 同 Miniredis，但额外返回替身服务器本身（供 FastForward 等
// 时间相关的断言）。
func MiniredisServer(t *testing.T) (*miniredis.Miniredis, redis.UniversalClient) {
	t.Helper()
	s := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: s.Addr()})
	t.Cleanup(func() {
		s.Close()
		_ = rdb.Close()
	})
	return s, rdb
}

// SQLite 打开一个内存 SQLite 库并返回连接，测试结束自动关闭。:memory: 的库
// 随连接存亡，且每个连接池私有——限单连接既保证库不消失，也让用例之间天然
// 隔离。SQLite 写串行，无行锁语法（states 的认领在此方言下不加 FOR UPDATE，
// 原子性由事务保证）。建表经 ent 的 Schema.Create 由调用方执行。
func SQLite(t *testing.T) *sql.DB {
	t.Helper()
	// _fk=1：ent/Atlas 的 sqlite 方言要求外键 pragma 随 DSN 开启
	db, err := sql.Open("sqlite", "file::memory:?_fk=1")
	if err != nil {
		t.Fatalf("打开 sqlite: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}
