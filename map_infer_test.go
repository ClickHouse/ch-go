package ch

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/proto"
)

// Map types whose key or value type contains a comma, like
// Map(String, DateTime64(3, 'UTC')), must be inferred.
func TestClient_MapInfer(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("Select", func(t *testing.T) {
		t.Parallel()

		t.Run("DateTime64", func(t *testing.T) {
			t.Parallel()
			ts := time.Date(2024, 1, 2, 3, 4, 5, 678_000_000, time.UTC)
			v := proto.NewMap[string, time.Time](new(proto.ColStr), new(proto.ColDateTime64))
			require.NoError(t, Conn(t).Do(ctx, Query{
				Body:   "SELECT map('k', toDateTime64('2024-01-02 03:04:05.678', 3, 'UTC')) AS v",
				Result: proto.Results{{Name: "v", Data: v}},
			}))
			require.Equal(t, 1, v.Rows())
			require.True(t, ts.Equal(v.Row(0)["k"]), "got %v", v.Row(0)["k"])
		})
		t.Run("Nested", func(t *testing.T) {
			t.Parallel()
			v := proto.NewMap[string, map[string]string](new(proto.ColStr),
				proto.NewMap[string, string](new(proto.ColStr), new(proto.ColStr)))
			require.NoError(t, Conn(t).Do(ctx, Query{
				Body:   "SELECT map('k', map('a', 'b')) AS v",
				Result: proto.Results{{Name: "v", Data: v}},
			}))
			require.Equal(t, map[string]map[string]string{"k": {"a": "b"}}, v.Row(0))
		})
		t.Run("Enum", func(t *testing.T) {
			t.Parallel()
			v := proto.NewMap[string, string](new(proto.ColEnum), new(proto.ColStr))
			require.NoError(t, Conn(t).Do(ctx, Query{
				Body:   "SELECT CAST(map('a', 'x'), 'Map(Enum8(\\'a\\' = 1, \\'b\\' = 2), String)') AS v",
				Result: proto.Results{{Name: "v", Data: v}},
			}))
			require.Equal(t, map[string]string{"a": "x"}, v.Row(0))
		})
		t.Run("ArrayOfMaps", func(t *testing.T) {
			t.Parallel()
			v := proto.NewMap[string, []map[string]string](new(proto.ColStr),
				proto.NewArray[map[string]string](proto.NewMap[string, string](new(proto.ColStr), new(proto.ColStr))))
			require.NoError(t, Conn(t).Do(ctx, Query{
				Body:   "SELECT map('k', [map('a', 'b')]) AS v",
				Result: proto.Results{{Name: "v", Data: v}},
			}))
			require.Equal(t, map[string][]map[string]string{"k": {{"a": "b"}}}, v.Row(0))
		})
	})
	t.Run("Insert", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)
		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE test_table (n Map(String, Map(String, String)), ts Map(String, DateTime64(3, 'UTC'))) " +
				"ENGINE = MergeTree ORDER BY tuple()",
		}))
		ts := time.Date(2024, 1, 2, 3, 4, 5, 678_000_000, time.UTC)

		nested := proto.NewMap[string, map[string]string](new(proto.ColStr),
			proto.NewMap[string, string](new(proto.ColStr), new(proto.ColStr)))
		nested.Append(map[string]map[string]string{"k": {"a": "b"}})
		times := proto.NewMap[string, time.Time](new(proto.ColStr),
			new(proto.ColDateTime64).WithPrecision(proto.PrecisionMilli).WithLocation(time.UTC))
		times.Append(map[string]time.Time{"k": ts})

		require.NoError(t, conn.Do(ctx, Query{
			Body: "INSERT INTO test_table VALUES",
			Input: proto.Input{
				{Name: "n", Data: nested},
				{Name: "ts", Data: times},
			},
		}))

		gotNested := proto.NewMap[string, map[string]string](new(proto.ColStr),
			proto.NewMap[string, string](new(proto.ColStr), new(proto.ColStr)))
		gotTimes := proto.NewMap[string, time.Time](new(proto.ColStr), new(proto.ColDateTime64))
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT n, ts FROM test_table",
			Result: proto.Results{
				{Name: "n", Data: gotNested},
				{Name: "ts", Data: gotTimes},
			},
		}))
		require.Equal(t, 1, gotNested.Rows())
		require.Equal(t, map[string]map[string]string{"k": {"a": "b"}}, gotNested.Row(0))
		require.True(t, ts.Equal(gotTimes.Row(0)["k"]), "got %v", gotTimes.Row(0)["k"])
	})
}
