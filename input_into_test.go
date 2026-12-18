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
		into  string // Expected Input.Into SQL, so the quoted name is checked.
	}{
		{"ASCII", "t", "t", "v", "v", `INSERT INTO "t" ("id","v") VALUES`},
		{"Latin", "t", "t", "prénom", "`prénom`", `INSERT INTO "t" ("id","prénom") VALUES`},
		{"Cyrillic", "t", "t", "имя", "`имя`", `INSERT INTO "t" ("id","имя") VALUES`},
		{"Japanese", "t", "t", "名前", "`名前`", `INSERT INTO "t" ("id","名前") VALUES`},
		{"Emoji", "t", "t", "😀", "`😀`", `INSERT INTO "t" ("id","😀") VALUES`},
		{"NoBreakSpace", "t", "t", "a\u00a0b", "`a\u00a0b`", "INSERT INTO \"t\" (\"id\",\"a\u00a0b\") VALUES"},
		{"Table", "café", "`café`", "v", "v", `INSERT INTO "café" ("id","v") VALUES`},
		{"Space", "t", "t", "a b", "`a b`", `INSERT INTO "t" ("id","a b") VALUES`},
		{"Quote", "t", "t", `a"b`, `"a\"b"`, `INSERT INTO "t" ("id","a\"b") VALUES`},
		{"Backslash", "t", "t", `a\b`, `"a\\b"`, `INSERT INTO "t" ("id","a\\b") VALUES`},
		{"Tab", "t", "t", "a\tb", `"a\tb"`, `INSERT INTO "t" ("id","a\tb") VALUES`},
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
			require.Equal(t, tc.into, input.Into(tc.table))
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
