package ch

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/proto"
)

type namedBytes []byte

func (b namedBytes) String() string { return "named" }

func TestParametersText(t *testing.T) {
	ts := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	got := Parameters(map[string]any{
		"bytes":     []byte("ab"),
		"empty":     []byte{},
		"nil_bytes": []byte(nil),
		"raw":       json.RawMessage(`{"a":1}`),
		"stringer":  namedBytes("ab"),
		"str":       "foo",
		"num":       100,
		"time":      ts,
		"ints":      []int{1, 2},
		"reader":    bytes.NewBufferString("ab"),
		"nil_time":  (*time.Time)(nil),
	})
	require.Equal(t, []proto.Parameter{
		{Key: "bytes", Value: "'ab'"},
		{Key: "empty", Value: "''"},
		{Key: "ints", Value: "'[1 2]'"},
		{Key: "nil_bytes", Value: "''"},
		{Key: "nil_time", Value: "'<nil>'"},
		{Key: "num", Value: "'100'"},
		{Key: "raw", Value: `'{"a":1}'`},
		{Key: "reader", Value: "'ab'"},
		{Key: "str", Value: "'foo'"},
		{Key: "stringer", Value: "'named'"},
		{Key: "time", Value: "'" + ts.String() + "'"},
	}, got)
}
