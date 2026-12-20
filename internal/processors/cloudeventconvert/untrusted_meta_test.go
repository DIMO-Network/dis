package cloudeventconvert

import (
	"context"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/stretchr/testify/require"
)

// Caller-supplied internal metadata (query params and cookies land in
// metadata on the HTTP inputs) is deleted before anything reads it, and the
// message body is left byte-for-byte unchanged.
func TestProcessMsgDeletesUntrustedMetadata(t *testing.T) {
	body := []byte(`{"z":1,"a":{"y":2,"b":1}}`)
	msg := service.NewMessage(body)
	for _, k := range untrustedInputMetadata {
		msg.MetaSetMut(k, "caller")
	}
	msg.MetaSetMut("X-Keep", "keep")

	(&cloudeventProcessor{}).processMsg(context.Background(), msg)

	for _, k := range untrustedInputMetadata {
		if k == "error" || k == "dimo_component" || k == "dimo_error_message" {
			continue // the error path may set these itself
		}
		_, ok := msg.MetaGet(k)
		require.False(t, ok, k)
	}
	v, ok := msg.MetaGet("X-Keep")
	require.True(t, ok)
	require.Equal(t, "keep", v)
	got, err := msg.AsBytes()
	require.NoError(t, err)
	require.Equal(t, string(body), string(got))
}
