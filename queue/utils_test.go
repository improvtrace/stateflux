package queue

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFibonacci(t *testing.T) {
	fib := Fibonacci()
	assert.Equal(t, 1, fib())
	assert.Equal(t, 1, fib())
	assert.Equal(t, 2, fib())
	assert.Equal(t, 3, fib())
	assert.Equal(t, 5, fib())
}

func TestFibonacciNext(t *testing.T) {
	assert.Equal(t, 2, FibonacciNext(1))
	assert.Equal(t, 3, FibonacciNext(2))
	assert.Equal(t, 5, FibonacciNext(3))
}

func TestAdjustRoutingKey(t *testing.T) {
	b := &RedisBroker{BaseBroker: NewBaseBroker(&Config{DefaultQueue: "dflt"})}

	sig := &Signature{UUID: "t", RoutingKey: "custom"}
	b.AdjustRoutingKey(sig)
	assert.Equal(t, "custom", sig.RoutingKey, "已指定路由不动")

	sig = &Signature{UUID: "t"}
	b.AdjustRoutingKey(sig)
	assert.Equal(t, "dflt", sig.RoutingKey, "空路由回落 DefaultQueue")
}
