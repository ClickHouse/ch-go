package ch

import (
	"fmt"
	"reflect"
	"sort"

	"github.com/ClickHouse/ch-go/proto"
)

// Parameters is a helper for building Query.Parameters.
//
// Each value is converted to text and enclosed in single quotes. ClickHouse
// decodes the quoted value before parsing it as the placeholder's declared
// type. Consequently, backslash escape sequences need to survive two
// ClickHouse parsing steps. For example, use `line 1\\nline 2` to receive a
// newline, or `line 1\\\\nline 2` to receive the literal characters \ and n.
//
// A byte slice ([]byte or a named type such as json.RawMessage) is sent as
// the text of its bytes, like a string. Other values use the %v format of
// fmt, so convert a value such as an io.Reader, a slice or a map to a string
// before you pass it.
//
// EXPERIMENTAL.
func Parameters(m map[string]any) []proto.Parameter {
	var out []proto.Parameter
	for k, v := range m {
		out = append(out, proto.Parameter{
			Key:   k,
			Value: "'" + parameterText(v) + "'",
		})
	}
	// Sorting to make output deterministic.
	sort.Slice(out, func(i, j int) bool {
		return out[i].Key < out[j].Key
	})

	return out
}

// parameterText returns the text of a parameter value: the bytes of a byte
// slice without a String method, or the %v format of any other value.
func parameterText(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case fmt.Stringer:
		// %v calls String and also handles a nil pointer, so a nil *time.Time
		// does not panic.
		return fmt.Sprintf("%v", v)
	}
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 {
		return string(rv.Bytes())
	}
	return fmt.Sprintf("%v", v)
}
