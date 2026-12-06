package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInput_IntoNonASCII(t *testing.T) {
	var col ColUInt8
	for _, tc := range []struct {
		name, table, column string
		expected            string
	}{
		{"ASCII", "t", "id", `INSERT INTO "t" ("id") VALUES`},
		{"Latin", "café", "prénom", `INSERT INTO "café" ("prénom") VALUES`},
		{"Cyrillic", "таблица", "имя", `INSERT INTO "таблица" ("имя") VALUES`},
		{"CJK", "表", "名前", `INSERT INTO "表" ("名前") VALUES`},
		{"Emoji", "😀", "😀", `INSERT INTO "😀" ("😀") VALUES`},
		{"NoBreakSpace", "a b", "a b", "INSERT INTO \"a b\" (\"a b\") VALUES"},
		{"Escapes", "a\"b\\c", "a\"b\\c\td", `INSERT INTO "a\"b\\c" ("a\"b\\c\td") VALUES`},
		{"InvalidUTF8", "a\xffb", "a\xffb", `INSERT INTO "a\xffb" ("a\xffb") VALUES`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := Input{{Name: tc.column, Data: &col}}
			require.Equal(t, tc.expected, input.Into(tc.table))
		})
	}
}
