package tasks

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// payloadCodec 是 Encode/Decode 往返的业务参数。
type payloadCodec struct {
	N int    `json:"n"`
	S string `json:"s"`
}

// TestPayloadCodec 断言发布约定的参数编解码：业务参数编码为单个 string Arg
// 承载的 JSON，handler 侧 Decode 回业务类型；非法 JSON 报错。
func TestPayloadCodec(t *testing.T) {
	arg, err := Encode(payloadCodec{N: 7, S: "x"})
	require.NoError(t, err)
	assert.Equal(t, "string", arg.Type)
	assert.JSONEq(t, `{"n":7,"s":"x"}`, arg.Value.(string))

	got, err := Decode[payloadCodec](arg.Value.(string))
	require.NoError(t, err)
	assert.Equal(t, payloadCodec{N: 7, S: "x"}, got)

	_, err = Decode[payloadCodec]("not json")
	assert.ErrorContains(t, err, "tasks: decode payload")

	_, err = Encode(make(chan int)) // 不可序列化的类型
	assert.ErrorContains(t, err, "tasks: encode payload")
}
