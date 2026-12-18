package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInput_Into(t *testing.T) {
	for _, tc := range []struct {
		name  string
		table string
		cols  []string
		want  string
	}{
		{"Plain", "logs", []string{"id", "body"}, `INSERT INTO "logs" ("id","body") VALUES`},
		{"Empty", "t", nil, `INSERT INTO "t" () VALUES`},
		// A non-ASCII character is written as is: the server does not read
		// \u and \U escapes in a quoted identifier.
		{"Latin", "t", []string{"id", "prénom"}, `INSERT INTO "t" ("id","prénom") VALUES`},
		{"Cyrillic", "t", []string{"имя"}, `INSERT INTO "t" ("имя") VALUES`},
		{"Japanese", "t", []string{"名前"}, `INSERT INTO "t" ("名前") VALUES`},
		{"Emoji", "t", []string{"😀"}, `INSERT INTO "t" ("😀") VALUES`},
		{"NoBreakSpace", "t", []string{"a\u00a0b"}, "INSERT INTO \"t\" (\"a\u00a0b\") VALUES"},
		{"Table", "café", []string{"v"}, `INSERT INTO "café" ("v") VALUES`},
		// ASCII names keep the escapes that they had.
		{"Space", "t", []string{"a b"}, `INSERT INTO "t" ("a b") VALUES`},
		{"Quote", "t", []string{`a"b`}, `INSERT INTO "t" ("a\"b") VALUES`},
		{"Backslash", "t", []string{`a\b`}, `INSERT INTO "t" ("a\\b") VALUES`},
		{"Tab", "t", []string{"a\tb"}, `INSERT INTO "t" ("a\tb") VALUES`},
		{"Newline", "t", []string{"a\nb"}, `INSERT INTO "t" ("a\nb") VALUES`},
		{"Control", "t", []string{"a\x00b\x01c\x7fd"}, `INSERT INTO "t" ("a\x00b\x01c\x7fd") VALUES`},
		{"Backtick", "t", []string{"a`b"}, "INSERT INTO \"t\" (\"a`b\") VALUES"},
		// A byte that is not UTF-8 keeps its value.
		{"InvalidUTF8", "t", []string{"a\xffb", "\xc3"}, `INSERT INTO "t" ("a\xffb","\xc3") VALUES`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var input Input
			for _, c := range tc.cols {
				input = append(input, InputColumn{Name: c})
			}
			require.Equal(t, tc.want, input.Into(tc.table))
		})
	}
}

func TestInput_Columns(t *testing.T) {
	require.Equal(t, `("id","prénom","a\"b")`, Input{{Name: "id"}, {Name: "prénom"}, {Name: `a"b`}}.Columns())
	// A name longer than the stack buffer.
	long := string(make([]byte, 100))
	require.Len(t, Input{{Name: long}}.Columns(), len(`("")`)+4*len(long))
}
