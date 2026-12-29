package verify

import (
	"errors"
	"fmt"
	"net"
	"net/url"
)

// ScratchDSN 把维护库 DSN 的库名替换为 name，其余（账号、主机、参数）保持
// 不变——验证库须由同一账号在同一个实例上创建。
func ScratchDSN(adminDSN, name string) (string, error) {
	u, err := url.Parse(adminDSN)
	if err != nil {
		return "", fmt.Errorf("verify: parse dsn: %w", err)
	}
	if name == "" {
		return "", errors.New("verify: database name is required")
	}
	u.Path, u.RawPath = "/"+name, ""
	return u.String(), nil
}

// WithPassword 把 DSN 里的密码替换为 password（用于验证错误凭据的处理）；
// DSN 不带账号时原样返回。
func WithPassword(dsn, password string) (string, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return "", fmt.Errorf("verify: parse dsn: %w", err)
	}
	if u.User == nil {
		return dsn, nil
	}
	u.User = url.UserPassword(u.User.Username(), password)
	return u.String(), nil
}

// FreePort 取一个当前空闲的本地回环端口：先监听再释放。返回到实际使用之间
// 存在被其他进程抢占的窗口，对验证工具足够。
func FreePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("verify: find free port: %w", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		return 0, fmt.Errorf("verify: release port: %w", err)
	}
	return port, nil
}
