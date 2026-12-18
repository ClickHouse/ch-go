package ch

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/proto"
)

// proto.Alias and proto.Wrap must keep the state prefix, Prepare and Infer of
// the wrapped column.
func TestClient_AliasStatefulColumns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := ConnOpt(t, Options{
		Settings: []Setting{
			{Key: "enable_json_type", Value: "1"},
			{Key: "output_format_native_write_json_as_string", Value: "1"},
		},
	})

	t.Run("ReadLowCardinality", func(t *testing.T) {
		// LowCardinality in SimpleAggregateFunction is the case that needs Alias.
		lc := new(proto.ColStr).LowCardinality()
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT CAST(toString(number) AS SimpleAggregateFunction(anyLast, LowCardinality(String))) AS x FROM numbers(3)",
			Result: proto.Results{
				{Name: "x", Data: proto.Alias(lc, "SimpleAggregateFunction(anyLast, LowCardinality(String))")},
			},
		}))
		require.Equal(t, 3, lc.Rows())
		for i, want := range []string{"0", "1", "2"} {
			require.Equal(t, want, lc.Row(i))
		}
	})
	t.Run("ReadArrayLowCardinality", func(t *testing.T) {
		arr := new(proto.ColStr).LowCardinality().Array()
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT [toString(number), 'x']::Array(LowCardinality(String)) AS x FROM numbers(3)",
			Result: proto.Results{
				{Name: "x", Data: proto.Alias(arr, "Array(LowCardinality(String))")},
			},
		}))
		require.Equal(t, 3, arr.Rows())
		require.Equal(t, []string{"2", "x"}, arr.Row(2))
	})
	t.Run("ReadJSON", func(t *testing.T) {
		SkipNoFeature(t, conn, proto.FeatureJSONStrings)
		var (
			js   proto.ColJSONStr
			rows []string
		)
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT toJSONString(map('a', number))::JSON(a UInt64) AS j FROM numbers(12)",
			Result: proto.Results{
				{Name: "j", Data: proto.Alias(&js, "JSON(a UInt64)")},
			},
			OnResult: func(ctx context.Context, b proto.Block) error {
				return js.ForEach(func(i int, s string) error {
					rows = append(rows, s)
					return nil
				})
			},
		}))
		require.Len(t, rows, 12)
		require.Equal(t, `{"a":0}`, rows[0])
		require.Equal(t, `{"a":11}`, rows[11])
	})
	t.Run("ReadEnum", func(t *testing.T) {
		// Enum needs Infer, so the alias type must reach the column.
		// Run the query twice to infer the same column again.
		var e proto.ColEnum
		res := proto.Results{
			{Name: "e", Data: proto.Alias(&e, "Enum8('a' = 1, 'b' = 2)")},
		}
		for i := 0; i < 2; i++ {
			require.NoError(t, conn.Do(ctx, Query{
				Body:   "SELECT CAST('b' AS Enum8('a' = 1, 'b' = 2)) AS e",
				Result: res,
			}), "pass %d", i)
			require.Equal(t, []string{"b"}, e.Values, "pass %d", i)
		}
	})
	t.Run("InsertLowCardinality", func(t *testing.T) {
		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE alias_lc (x LowCardinality(String)) ENGINE = Memory",
		}))
		in := new(proto.ColStr).LowCardinality()
		in.AppendArr([]string{"a", "b", "a"})
		require.NoError(t, conn.Do(ctx, Query{
			Body:  "INSERT INTO alias_lc VALUES",
			Input: proto.Input{{Name: "x", Data: proto.Alias(in, "LowCardinality(String)")}},
		}))

		out := new(proto.ColStr).LowCardinality()
		require.NoError(t, conn.Do(ctx, Query{
			Body:   "SELECT x FROM alias_lc",
			Result: proto.Results{{Name: "x", Data: out}},
		}))
		require.Equal(t, 3, out.Rows())
		require.Equal(t, "a", out.Row(0))
		require.Equal(t, "b", out.Row(1))
		require.Equal(t, "a", out.Row(2))
	})
	t.Run("InsertJSON", func(t *testing.T) {
		SkipNoFeature(t, conn, proto.FeatureJSONStrings)
		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE alias_json (j JSON) ENGINE = Memory",
		}))
		in := new(proto.ColJSONStr)
		in.Append(`{"a":1}`)
		require.NoError(t, conn.Do(ctx, Query{
			Body:  "INSERT INTO alias_json VALUES",
			Input: proto.Input{{Name: "j", Data: proto.Alias(in, "JSON")}},
		}))

		var out proto.ColJSONStr
		require.NoError(t, conn.Do(ctx, Query{
			Body:   "SELECT j FROM alias_json",
			Result: proto.Results{{Name: "j", Data: &out}},
		}))
		require.Equal(t, 1, out.Rows())
		require.Equal(t, `{"a":1}`, out.First())
	})
	t.Run("InsertEnum", func(t *testing.T) {
		// The Enum values are mapped on Prepare, the type is inferred from the
		// table.
		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE alias_enum (e Enum8('a' = 1, 'b' = 2)) ENGINE = Memory",
		}))
		var in proto.ColEnum
		in.Append("b")
		in.Append("a")
		input := proto.Input{{Name: "e", Data: proto.Alias(&in, "Enum8('a' = 1, 'b' = 2)")}}
		require.NoError(t, conn.Do(ctx, Query{
			Body:  "INSERT INTO alias_enum VALUES",
			Input: input,
		}))

		var out proto.ColEnum
		require.NoError(t, conn.Do(ctx, Query{
			Body:   "SELECT e FROM alias_enum",
			Result: proto.Results{{Name: "e", Data: proto.Alias(&out, "Enum8('a' = 1, 'b' = 2)")}},
		}))
		require.Equal(t, []string{"b", "a"}, out.Values)
	})
}
