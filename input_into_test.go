package ch

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/proto"
)

// Input.Into must write column and table names that the server reads back as
// the same names, including non-ASCII ones.
func TestClient_InputInto(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		table string // Name of the table.
		ident string // Table name, as written in DDL.
		col   string // Name of the column.
		cdecl string // Column name, as written in DDL.
	}{
		{"ASCII", "t", "t", "v", "v"},
		{"Latin", "t", "t", "prénom", "`prénom`"},
		{"Cyrillic", "t", "t", "имя", "`имя`"},
		{"Japanese", "t", "t", "名前", "`名前`"},
		{"Emoji", "t", "t", "😀", "`😀`"},
		{"NoBreakSpace", "t", "t", "a\u00a0b", "`a\u00a0b`"},
		{"Table", "café", "`café`", "v", "v"},
		{"Space", "t", "t", "a b", "`a b`"},
		{"Quote", "t", "t", `a"b`, `"a\"b"`},
		{"Backslash", "t", "t", `a\b`, `"a\\b"`},
		{"Tab", "t", "t", "a\tb", `"a\tb"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			conn := Conn(t)

			require.NoError(t, conn.Do(ctx, Query{
				Body: "CREATE TABLE " + tc.ident + " (id UInt8, " + tc.cdecl + " String) ENGINE = Memory",
			}))

			id := proto.ColUInt8{1}
			name := new(proto.ColStr)
			name.Append("x")
			input := proto.Input{
				{Name: "id", Data: &id},
				{Name: tc.col, Data: name},
			}
			require.NoError(t, conn.Do(ctx, Query{
				Body:  input.Into(tc.table),
				Input: input,
			}), input.Into(tc.table))

			var got proto.ColStr
			require.NoError(t, conn.Do(ctx, Query{
				Body:   "SELECT " + tc.cdecl + " FROM " + tc.ident,
				Result: proto.Results{{Name: tc.col, Data: &got}},
			}))
			require.Equal(t, 1, got.Rows())
			require.Equal(t, "x", got.Row(0))
		})
	}
}
