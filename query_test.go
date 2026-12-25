package ch

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/go-faster/errors"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	pkgversion "github.com/ClickHouse/ch-go/internal/version"
	"github.com/ClickHouse/ch-go/proto"
)

func requireEqual[T any](t *testing.T, a, b proto.ColumnOf[T]) {
	t.Helper()
	require.Equal(t, a.Rows(), b.Rows(), "rows count should match")
	for i := 0; i < a.Rows(); i++ {
		require.Equalf(t, a.Row(i), b.Row(i), "[%d]", i)
	}
}

func TestClientQueryIdentity(t *testing.T) {
	hostname, err := os.Hostname()
	require.NoError(t, err)
	if hostname == "" {
		t.Skip("nonempty local hostname required to verify hostname propagation")
	}

	pkg := pkgversion.Get()
	version := strings.TrimPrefix(pkg.Raw, "v")
	if version == "" {
		version = fmt.Sprintf("%d.%d.%d", pkg.Major, pkg.Minor, pkg.Patch)
	}

	for _, name := range []string{"", "app/v1"} {
		t.Run(fmt.Sprintf("client_name=%q", name), func(t *testing.T) {
			client := ConnOpt(t, Options{ClientName: name})
			var hostnames, names proto.ColStr
			require.NoError(t, client.Do(t.Context(), Query{
				Body: "SELECT client_hostname, client_name FROM system.processes WHERE query_id = currentQueryID()",
				Result: proto.Results{
					{Name: "client_hostname", Data: &hostnames},
					{Name: "client_name", Data: &names},
				},
			}))
			require.Equal(t, 1, hostnames.Rows())
			require.Equal(t, hostname, hostnames.Row(0))

			expected := "clickhouse/ch-go/" + version + " " + expectedClientMetadata()
			if name != "" {
				expected = name + " " + expected
			}

			require.Equal(t, 1, names.Rows())
			require.Equal(t, expected, names.Row(0))
		})
	}
}

func TestWithTotals(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := Conn(t)
	var n proto.ColUInt64
	var c proto.ColUInt64

	var data []uint64
	query := Query{
		Body: `
			SELECT
				number AS n,
				COUNT() AS c
			FROM (
				SELECT number FROM system.numbers LIMIT 100
			) GROUP BY n WITH TOTALS
		`,
		Result: proto.Results{
			{Name: "n", Data: &n},
			{Name: "c", Data: &c},
		},
		OnResult: func(ctx context.Context, b proto.Block) error {
			data = append(data, c...)
			return nil
		},
	}
	require.NoError(t, conn.Do(ctx, query))
	require.Equal(t, 101, len(data))
	require.Equal(t, uint64(100), data[100])
}

func TestDateTimeOverflow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := Conn(t)
	var data proto.ColDateTime
	query := Query{
		Body: "SELECT toDateTime('2061-02-01 00:00:00') as v",
		Result: proto.Results{
			{Name: "v", Data: &data},
		},
	}
	require.NoError(t, conn.Do(ctx, query))
	require.Equal(t, 1, data.Rows())
	require.Equal(t, "2061-02-01 00:00:00", data.Row(0).Format("2006-01-02 15:04:05"))
}

func TestProtoVersion(t *testing.T) {
	t.Skip("Long")
	t.Parallel()
	for ver := 54451; ver <= proto.Version; ver++ {
		v := ver
		t.Run(fmt.Sprintf("%d", v), func(t *testing.T) {
			t.Parallel()
			t.Run("Select", func(t *testing.T) {
				ctx := context.Background()
				conn := ConnOpt(t, Options{
					ProtocolVersion: v,
				})
				var data proto.ColUInt8
				query := Query{
					Body: "SELECT 1",
					Result: proto.Results{
						{Name: "1", Data: &data},
					},
				}
				require.NoError(t, conn.Do(ctx, query))
				require.Equal(t, 1, data.Rows())
			})
			t.Run("Insert", func(t *testing.T) {
				ctx := context.Background()
				conn := ConnOpt(t, Options{
					ProtocolVersion: v,
				})
				require.NoError(t, conn.Do(ctx, Query{
					Body: "CREATE TABLE IF NOT EXISTS test_table (id UInt64) ENGINE = Null",
				}))
				query := Query{
					Body: "INSERT INTO test_table VALUES",
					Input: proto.Input{
						{Name: "id", Data: proto.ColUInt64{1, 2, 3, 4}},
					},
				}
				require.NoError(t, conn.Do(ctx, query))
			})
		})
	}
}

func TestClient_Query(t *testing.T) {
	ctx := context.Background()
	t.Parallel()
	t.Run("Insert", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		createTable := Query{
			Body: "CREATE TABLE test_table (id UInt8) ENGINE = MergeTree ORDER BY id",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := proto.ColUInt8{1, 2, 3, 4}
		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "id", Data: &data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		var gotData proto.ColUInt8
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "id", Data: &gotData},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Len(t, data, 4)
		require.Equal(t, data, gotData)
	})
	t.Run("InsertHelper", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		createTable := Query{
			Body: "CREATE TABLE test_table (id UInt8) ENGINE = MergeTree ORDER BY id",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := proto.ColUInt8{1, 2, 3, 4}
		input := proto.Input{
			{Name: "id", Data: &data},
		}
		insertQuery := Query{
			Body:  input.Into("test_table"),
			Input: input,
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		var gotData proto.ColUInt8
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "id", Data: &gotData},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Len(t, data, 4)
		require.Equal(t, data, gotData)
	})
	t.Run("InsertEnum8", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		createTable := Query{
			Body: "CREATE TABLE test_table (v Enum8('foo' = 1, 'bar' = 2)) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := proto.ColEnum{
			Values: []string{"foo", "bar"},
		}
		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: &data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		var gotData proto.ColEnum
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: &gotData},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Equal(t, data.Values, gotData.Values)
		t.Log(gotData.Values)
	})
	t.Run("InsertEnum16", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		createTable := Query{
			Body: "CREATE TABLE test_table (v Enum16('foo' = 1, 'bar' = 2)) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := proto.ColEnum{
			Values: []string{"foo", "bar"},
		}
		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: &data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		var gotData proto.ColEnum
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: &gotData},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Equal(t, data.Values, gotData.Values)
		t.Log(gotData.Values)
	})
	t.Run("InsertTuple", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		createTable := Query{
			Body: "CREATE TABLE test_table (v Tuple(String, Int64)) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		const rows = 50
		var (
			dataStr proto.ColStr
			dataInt proto.ColInt64
		)
		for i := 0; i < rows; i++ {
			dataStr.Append(fmt.Sprintf("<%d>", i))
			dataInt = append(dataInt, int64(i))
		}

		data := proto.ColTuple{&dataStr, &dataInt}
		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: &data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		gotData := proto.ColTuple{new(proto.ColStr), new(proto.ColInt64)}
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: gotData},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Equal(t, rows, gotData.Rows())
		require.Equal(t, data, gotData)
	})
	t.Run("InsertStream", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		createTable := Query{
			Body: "CREATE TABLE test_table (id UInt8) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		const (
			blocks = 5 // total blocks
			size   = 4 // rows in single blocks
		)
		var (
			data  proto.ColUInt8
			total int
		)
		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "id", Data: &data},
			},
			OnInput: func(ctx context.Context) error {
				data = append(data[:0], uint8(total), 2, 3, 4)
				total++
				if total >= blocks {
					return io.EOF
				}
				return nil
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		var (
			gotTotal int
			gotData  proto.ColUInt8
		)
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "id", Data: &gotData},
			},
			OnResult: func(ctx context.Context, b proto.Block) error {
				gotTotal += len(gotData)
				return nil
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Equal(t, blocks*size, gotTotal)
	})
	t.Run("InsertArr", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE test_array_table (id UInt8, v Array(String)) ENGINE = MergeTree ORDER BY id",
		}), "create table")

		values := [][]string{
			{"foo", "bar", "Baz"},
			{"Hello", "World!"},
			{"ClickHouse", "", "Goes", "", "Fasta!"},
		}

		arr := new(proto.ColStr).Array()
		for _, v := range values {
			arr.Append(v)
		}

		insertArr := Query{
			Body: "INSERT INTO test_array_table VALUES",
			Input: []proto.InputColumn{
				{Name: "id", Data: proto.ColUInt8{1, 2, 3}},
				{Name: "v", Data: arr},
			},
		}
		require.NoError(t, conn.Do(ctx, insertArr), "insert")

		gotArr := new(proto.ColStr).Array()
		selectArr := Query{
			Body: "SELECT v FROM test_array_table",
			Result: proto.Results{
				{Name: "v", Data: gotArr},
			},
		}
		require.NoError(t, conn.Do(ctx, selectArr), "select")
		requireEqual[[]string](t, arr, gotArr)
		require.Equal(t, arr.Offsets, gotArr.Offsets)
	})
	t.Run("SelectOne", func(t *testing.T) {
		t.Parallel()
		// Select single row.
		var data proto.ColUInt8
		selectOne := Query{
			Body: "SELECT 1 AS one",
			Result: proto.Results{
				{
					Name: "one",
					Data: &data,
				},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectOne))
		require.Len(t, data, 1)
		require.Equal(t, byte(1), data[0])
	})
	t.Run("SelectInt128", func(t *testing.T) {
		t.Parallel()
		var (
			signed   proto.ColInt128
			unsigned proto.ColUInt128
		)
		selectOne := Query{
			Body: "SELECT toInt128(-109331) as signed, toUInt128(4012) as unsigned",
			Result: proto.Results{
				{Name: "signed", Data: &signed},
				{Name: "unsigned", Data: &unsigned},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectOne))
		require.Len(t, signed, 1)
		require.Len(t, unsigned, 1)

		expectedSigned := proto.ColInt128{proto.Int128FromInt(-109331)}
		require.Equal(t, expectedSigned, signed)
		expectedUnsigned := proto.ColUInt128{proto.UInt128FromInt(4012)}
		require.Equal(t, expectedUnsigned, unsigned)
	})
	t.Run("Exception", func(t *testing.T) {
		t.Parallel()
		drop := Query{Body: "DROP TABLE _3_"}
		err := Conn(t).Do(ctx, drop)
		ex, ok := AsException(err)
		t.Logf("%#v", ex)
		require.True(t, ok)
		require.True(t, IsException(err))
		require.True(t, IsErr(err, proto.ErrUnknownTable))
	})
	t.Run("SelectStr", func(t *testing.T) {
		t.Parallel()
		// Select single string row.
		var data proto.ColStr
		require.NoError(t, Conn(t).Do(ctx, Query{
			Body: "SELECT 'foo' AS s",
			Result: proto.Results{
				{
					Name: "s",
					Data: &data,
				},
			},
		}))
		require.Equal(t, 1, data.Rows())
		require.Equal(t, "foo", data.First())
	})
	t.Run("SelectArr", func(t *testing.T) {
		t.Parallel()
		arr := new(proto.ColUInt8).Array()
		require.NoError(t, Conn(t).Do(ctx, Query{
			Body: "SELECT [1, 2, 3] AS arr",
			Result: proto.Results{
				{Name: "arr", Data: arr},
			},
		}))
		require.Equal(t, 1, arr.Rows())
		require.Equal(t, 3, len(arr.Row(0)))
		require.Equal(t, []uint8{1, 2, 3}, arr.Row(0))
	})
	t.Run("SelectIPv4", func(t *testing.T) {
		t.Parallel()
		var data proto.ColIPv4
		require.NoError(t, Conn(t).Do(ctx, Query{
			Body: "SELECT toIPv4('127.1.1.5') AS ip",
			Result: proto.Results{
				{Name: "ip", Data: &data},
			},
		}))
		require.Equal(t, 1, data.Rows())
		t.Logf("%v %s", data[0], data[0].ToIP())
		require.Equal(t, netip.MustParseAddr("127.1.1.5"), data[0].ToIP())
	})
	t.Run("SelectIPv6", func(t *testing.T) {
		t.Parallel()
		var data proto.ColIPv6
		selectArr := Query{
			Body: "SELECT toIPv6('2001:0DB8:AC10:FE01:FEED:BABE:CAFE:F00D') AS ip",
			Result: proto.Results{
				{Name: "ip", Data: &data},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectArr))
		require.Equal(t, 1, data.Rows())
		t.Logf("%v %s", data[0], data[0].ToIP())
		expected := netip.MustParseAddr("2001:db8:ac10:fe01:feed:babe:cafe:f00d")
		require.Equal(t, expected, data[0].ToIP())
	})
	t.Run("SelectDateTime", func(t *testing.T) {
		t.Parallel()
		const (
			tz = "Europe/Moscow"
			dt = "2019-01-01 00:00:00"
		)
		var data proto.ColDateTime
		selectArr := Query{
			Body: fmt.Sprintf("SELECT toDateTime('%s', '%s') as time", dt, tz),
			Result: proto.Results{
				{Name: "time", Data: &data},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectArr))
		require.Equal(t, 1, data.Rows())
		loc, err := time.LoadLocation(tz)
		require.NoError(t, err)
		exp, err := time.ParseInLocation("2006-01-02 15:04:05", dt, loc)
		v := data.Row(0).In(loc)
		require.NoError(t, err)
		require.True(t, exp.Equal(v))
		t.Logf("%s %d", v, v.Unix())
	})
	t.Run("UUID", func(t *testing.T) {
		t.Parallel()
		v := uuid.MustParse(`9e1cf0cf-4b82-4237-a6ed-6ad549907fb0`)
		var data proto.ColUUID
		require.NoError(t, Conn(t).Do(ctx, Query{
			Body: fmt.Sprintf(`SELECT '%s'::UUID as v`, v),
			Result: proto.Results{
				{Name: "v", Data: &data},
			},
		}))
		require.Equal(t, 1, data.Rows())
		require.Equal(t, v, data[0])
	})
	t.Run("IPv4", func(t *testing.T) {
		t.Parallel()
		var data proto.ColIPv4
		require.NoError(t, Conn(t).Do(ctx, Query{
			Body: `SELECT toIPv4('10.10.0.1') as v`,
			Result: proto.Results{
				{Name: "v", Data: &data},
			},
		}))
		require.Equal(t, 1, data.Rows())
		require.Equal(t, netip.MustParseAddr("10.10.0.1"), data[0].ToIP())
	})
	t.Run("InsertDateTime", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)
		createTable := Query{
			Body: "CREATE TABLE test_table (d DateTime) ENGINE = MergeTree ORDER BY d",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := proto.ColDateTime{Data: []proto.DateTime{1546290000}}
		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "d", Data: &data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		var gotData proto.ColDateTime
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "d", Data: &gotData},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Equal(t, 1, data.Rows())
		require.Equal(t, data, gotData)
	})
	t.Run("InsertDateTime64", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		p := proto.PrecisionNano
		createTable := Query{
			Body: fmt.Sprintf("CREATE TABLE test_table (d DateTime64(%d)) ENGINE = MergeTree ORDER BY d", p),
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := proto.ColDateTime64{
			Data: []proto.DateTime64{
				proto.DateTime64(time.Unix(1546290000, 0).UnixNano()),
			},
		}
		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "d", Data: data.WithPrecision(p)},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		t.Run("Read", func(t *testing.T) {
			var gotData proto.ColDateTime64
			selectData := Query{
				Body: "SELECT * FROM test_table",
				Result: proto.Results{
					{Name: "d", Data: &gotData},
				},
			}
			require.NoError(t, conn.Do(ctx, selectData), "select")
			require.Equal(t, 1, data.Rows())
			require.Equal(t, data, gotData)
		})
	})
	t.Run("ArrayFixedStr", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)
		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE test_table (v Array(FixedString(10))) ENGINE = MergeTree ORDER BY tuple()",
		}), "create table")

		v := (&proto.ColFixedStr{Size: 10}).Array()

		v.Append([][]byte{
			bytes.Repeat([]byte("a"), 10),
			bytes.Repeat([]byte("b"), 10),
			bytes.Repeat([]byte("c"), 10),
		})
		v.Append([][]byte{
			bytes.Repeat([]byte("d"), 10),
			bytes.Repeat([]byte("e"), 10),
			bytes.Repeat([]byte("f"), 10),
		})

		require.NoError(t, conn.Do(ctx, Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: v},
			},
		}), "insert")
	})
	t.Run("ArrayLowCardinality", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)
		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE test_table (v Array(LowCardinality(String))) ENGINE = MergeTree ORDER BY tuple()",
		}), "create table")

		v := new(proto.ColStr).LowCardinality().Array()
		v.Append([]string{"foo", "bar"})
		v.Append([]string{"baz"})

		require.NoError(t, conn.Do(ctx, Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: v},
			},
		}), "insert")

		gotData := new(proto.ColStr).LowCardinality().Array()
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: gotData},
			},
		}), "select")

		assert.Equal(t, []string{"foo", "bar"}, gotData.Row(0))
		assert.Equal(t, []string{"baz"}, gotData.Row(1))
	})
	t.Run("InsertLowCardinalityString", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)
		createTable := Query{
			Body: "CREATE TABLE test_table (v LowCardinality(String)) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		expected := []string{
			"One", "Two", "One", "Two", "One", "Two", "Two", "Two", "One", "One",
		}
		data := new(proto.ColStr).LowCardinality()
		data.AppendArr(expected)

		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		gotData := new(proto.ColStr).LowCardinality()
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: gotData},
			},
		}), "select")
		requireEqual[string](t, data, gotData)
	})
	t.Run("InsertArrayLowCardinalityString", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE test_table (v Array(LowCardinality(String))) ENGINE = MergeTree ORDER BY tuple()",
		}), "create table")

		data := [][]string{
			{"foo", "bar", "baz"},
			{"foo"},
			{"bar", "bar"},
			{"foo", "foo"},
			{"bar", "bar", "bar", "bar"},
		}
		col := new(proto.ColStr).LowCardinality().Array()
		for _, v := range data {
			col.Append(v)
		}

		require.NoError(t, conn.Do(ctx, Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: col},
			},
		}), "insert")

		gotData := new(proto.ColStr).LowCardinality().Array()
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: gotData},
			},
		}), "select")
		requireEqual[[]string](t, col, gotData)
	})
	t.Run("SelectArray", func(t *testing.T) {
		t.Parallel()
		arr := new(proto.ColUInt8).Array()
		selectArr := Query{
			Body: "SELECT [1, 2, 3, 4]::Array(UInt8) as v",
			Result: proto.Results{
				{Name: "v", Data: arr},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectArr))
		require.Equal(t, []uint8{1, 2, 3, 4}, arr.Row(0))
	})
	t.Run("SelectArrayOf", func(t *testing.T) {
		t.Parallel()
		arr := new(proto.ColStr).Array()
		selectArr := Query{
			Body:   "SELECT ['foo', 'bar', 'baz']::Array(String) as v",
			Result: arr.Results("v"),
		}
		require.NoError(t, Conn(t).Do(ctx, selectArr))
		require.Equal(t, 1, arr.Rows())
		require.Equal(t, []string{"foo", "bar", "baz"}, arr.Row(0))
	})
	t.Run("SelectRand", func(t *testing.T) {
		t.Parallel()
		const numbers = 15_249_611
		var (
			data  proto.ColUInt32
			total int
		)
		selectRand := Query{
			Body: fmt.Sprintf("SELECT rand() as v FROM numbers(%d)", numbers),
			OnResult: func(ctx context.Context, b proto.Block) error {
				total += len(data)
				return nil
			},
			Result: proto.Results{
				{
					Name: "v",
					Data: &data,
				},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectRand))
		require.Equal(t, numbers, total)
	})
	t.Run("InsertMapOfStringInt64", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)
		createTable := Query{
			Body: "CREATE TABLE test_table (v Map(String, Int64)) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := &proto.ColMap[string, int64]{
			Keys:   new(proto.ColStr),
			Values: new(proto.ColInt64),
		}
		data.AppendArr([]map[string]int64{
			{
				"foo": 1,
				"bar": 100,
			},
			{
				"clickhouse_1": -7,
				"clickhouse_2": 130,
				"clickhouse_3": 110,
			},
		})

		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		gotData := &proto.ColMap[string, int64]{
			Keys:   new(proto.ColStr),
			Values: new(proto.ColInt64),
		}
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: gotData},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Equal(t, data.Rows(), gotData.Rows())
		for i := 0; i < data.Rows(); i++ {
			require.Equal(t, data.Row(i), gotData.Row(i))
		}
	})
	t.Run("InsertNullableString", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)
		createTable := Query{
			Body: "CREATE TABLE test_table (v Nullable(String)) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := &proto.ColNullable[string]{
			Values: new(proto.ColStr),
		}
		data.AppendArr([]proto.Nullable[string]{
			proto.Null[string](),
			proto.NewNullable("hello"),
			proto.NewNullable("world"),
			proto.Null[string](),
			proto.Null[string](),
			proto.NewNullable("end"),
		})

		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		gotData := &proto.ColNullable[string]{
			Values: new(proto.ColStr),
		}
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: gotData},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Equal(t, data.Rows(), gotData.Rows())
		for i := 0; i < data.Rows(); i++ {
			require.Equal(t, data.Row(i), gotData.Row(i))
		}
	})
	t.Run("InsertDecimal32", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)
		createTable := Query{
			Body: "CREATE TABLE test_table (v Decimal32(2)) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		var data proto.ColDecimal32
		data.Append(1234)
		data.Append(5678)

		insertQuery := Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: proto.Alias(&data, "Decimal(9, 2)")},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		var gotData proto.ColDecimal32
		selectData := Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: proto.Alias(&gotData, "Decimal(9, 2)")},
			},
		}
		require.NoError(t, conn.Do(ctx, selectData), "select")
		require.Equal(t, data.Rows(), gotData.Rows())
		for i := 0; i < data.Rows(); i++ {
			require.Equal(t, data.Row(i), gotData.Row(i))
		}
	})
	t.Run("InsertGeoPoint", func(t *testing.T) {
		t.Parallel()
		conn := ConnOpt(t, Options{
			Settings: []Setting{
				// https://clickhouse.com/docs/en/sql-reference/data-types/geo/
				SettingInt("allow_experimental_geo_types", 1),
			},
		})
		require.NoError(t, conn.Do(ctx, Query{
			Body: "CREATE TABLE test_table (v Point) ENGINE = MergeTree ORDER BY tuple()",
		}), "create table")

		data := new(proto.ColPoint)
		data.AppendArr([]proto.Point{
			{X: 1, Y: 0},
			{X: 0, Y: 1},
			{X: 1, Y: 1},
			{X: 0, Y: 0},
			{X: 0, Y: -1},
		})
		require.NoError(t, conn.Do(ctx, Query{
			Body: "INSERT INTO test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "v", Data: data},
			},
		}), "insert")

		gotData := new(proto.ColPoint)
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT * FROM test_table",
			Result: proto.Results{
				{Name: "v", Data: gotData},
			},
		}), "select")

		require.Equal(t, data.Rows(), gotData.Rows())
		for i := 0; i < data.Rows(); i++ {
			require.Equal(t, data.Row(i), gotData.Row(i))
		}
	})
	t.Run("SelectInterval", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		data := new(proto.ColInterval)
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT toIntervalWeek(1) AS w",
			Result: proto.Results{
				{Name: "w", Data: data},
			},
		}), "select table")
		require.Equal(t, proto.Interval{Scale: proto.IntervalWeek, Value: 1}, data.Row(0))
	})
	t.Run("SelectNothing", func(t *testing.T) {
		t.Parallel()
		conn := Conn(t)

		data := proto.NewColNullable[proto.Nothing](new(proto.ColNothing))
		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT NULL as w",
			Result: proto.Results{
				{Name: "w", Data: data},
			},
		}), "select table")
		require.False(t, data.Row(0).Set)
	})
	t.Run("NotUTF8", func(t *testing.T) {
		// https://github.com/ClickHouse/ch-go/issues/226
		t.Parallel()
		conn := Conn(t)
		data := &proto.ColUInt8{}

		err := conn.Do(ctx, Query{
			Body: "SELECT 错误 as w",
			Result: proto.Results{
				{Name: "w", Data: data},
			},
		})
		require.True(t, IsErr(err, proto.ErrSyntaxError), "%v", err)
		require.Equal(t, 0, data.Rows())

		require.NoError(t, conn.Do(ctx, Query{
			Body: "SELECT 1 as w",
			Result: proto.Results{
				{Name: "w", Data: data},
			},
		}), "select table")
	})
	t.Run("InsertJSONStr", func(t *testing.T) {
		t.Parallel()
		conn := ConnOpt(t, Options{
			Settings: []Setting{
				{Key: "enable_json_type", Value: "1"},
				{Key: "output_format_native_write_json_as_string", Value: "1"},
			},
		})
		SkipNoFeature(t, conn, proto.FeatureJSONStrings)

		createTable := Query{
			Body: "CREATE TABLE json_test_table (c JSON) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := proto.ColJSONStr{}
		data.Append(`{"x":"test1"}`)

		insertQuery := Query{
			Body: "INSERT INTO json_test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "c", Data: &data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		t.Run("Read", func(t *testing.T) {
			// Select single JSON row.
			var data proto.ColJSONStr
			require.NoError(t, conn.Do(ctx, Query{
				Body: `SELECT '{"x":"test1"}'::JSON AS j`,
				Result: proto.Results{
					{
						Name: "j",
						Data: &data,
					},
				},
			}))
			require.Equal(t, 1, data.Rows())
			require.Equal(t, `{"x":"test1"}`, data.First())
		})
	})
	t.Run("InsertArrayJSONStr", func(t *testing.T) {
		t.Parallel()
		conn := ConnOpt(t, Options{
			Settings: []Setting{
				{Key: "enable_json_type", Value: "1"},
				{Key: "output_format_native_write_json_as_string", Value: "1"},
			},
		})
		SkipNoFeature(t, conn, proto.FeatureJSONStrings)

		createTable := Query{
			Body: "CREATE TABLE json_test_table (c Array(JSON)) ENGINE = MergeTree ORDER BY tuple()",
		}
		require.NoError(t, conn.Do(ctx, createTable), "create table")

		data := proto.NewArray[string](&proto.ColJSONStr{})
		data.Append([]string{`{"x":"test1"}`, `{"y":"test2"}`})

		insertQuery := Query{
			Body: "INSERT INTO json_test_table VALUES",
			Input: []proto.InputColumn{
				{Name: "c", Data: data},
			},
		}
		require.NoError(t, conn.Do(ctx, insertQuery), "insert")

		t.Run("Read", func(t *testing.T) {
			// Select single Array(JSON) row.
			data := proto.NewArray[string](&proto.ColJSONStr{})
			require.NoError(t, conn.Do(ctx, Query{
				Body: `SELECT ['{"x":"test1"}', '{"y":"test2"}']::Array(JSON) AS j`,
				Result: proto.Results{
					{
						Name: "j",
						Data: data,
					},
				},
			}))
			require.Equal(t, 1, data.Rows())
			require.Equal(t, []string{`{"x":"test1"}`, `{"y":"test2"}`}, data.Row(0))
		})
	})
}

func TestClientCompression(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	testCompression := func(c Compression) func(t *testing.T) {
		return func(t *testing.T) {
			t.Parallel()
			conn := func(t *testing.T) *Client {
				return ConnOpt(t, Options{
					Compression: c,
					Settings: []Setting{
						{
							Important: true,
							Key:       "network_compression_method",
							Value:     c.String(),
						},
					},
				})
			}
			t.Run("SelectStr", func(t *testing.T) {
				t.Parallel()
				// Select single string row.
				var data proto.ColStr
				selectStr := Query{
					Body: "SELECT 'foo' AS s",
					Result: proto.Results{
						{
							Name: "s",
							Data: &data,
						},
					},
				}
				require.NoError(t, conn(t).Do(ctx, selectStr))
				require.Equal(t, 1, data.Rows())
				require.Equal(t, "foo", data.First())
			})
			t.Run("Insert", func(t *testing.T) {
				t.Parallel()
				client := conn(t)
				createTable := Query{
					Body: "CREATE TABLE test_table (id UInt8) ENGINE = MergeTree ORDER BY id",
				}
				require.NoError(t, client.Do(ctx, createTable), "create table")

				data := proto.ColUInt8{1, 2, 3, 4}
				insertQuery := Query{
					Body: "INSERT INTO test_table VALUES",
					Input: []proto.InputColumn{
						{Name: "id", Data: &data},
					},
				}
				require.NoError(t, client.Do(ctx, insertQuery), "insert")

				var gotData proto.ColUInt8
				selectData := Query{
					Body: "SELECT * FROM test_table",
					Result: proto.Results{
						{Name: "id", Data: &gotData},
					},
				}
				require.NoError(t, client.Do(ctx, selectData), "select")
				require.Len(t, data, 4)
				require.Equal(t, data, gotData)
			})
			t.Run("InsertBig", func(t *testing.T) {
				t.Parallel()
				client := conn(t)
				createTable := Query{
					Body: "CREATE TABLE test_table_big (v String) ENGINE = MergeTree ORDER BY tuple()",
				}
				require.NoError(t, client.Do(ctx, createTable), "create table")

				data := proto.ColStr{}
				s := rand.NewSource(10)
				r := rand.New(s)
				buf := make([]byte, 1024)
				_, err := io.ReadFull(r, buf)
				require.NoError(t, err)
				for i := 0; i < 1200; i++ {
					data.AppendBytes(buf)
				}
				insertQuery := Query{
					Body: "INSERT INTO test_table_big VALUES",
					Input: []proto.InputColumn{
						{Name: "v", Data: &data},
					},
				}
				require.NoError(t, client.Do(ctx, insertQuery), "insert")

				// The block is above 1MB, so it is sent as more than one compressed block.
				var (
					gotData proto.ColStr
					gotRows int
				)
				selectData := Query{
					Body: "SELECT v FROM test_table_big",
					Result: proto.Results{
						{Name: "v", Data: &gotData},
					},
					OnResult: func(ctx context.Context, b proto.Block) error {
						for i := 0; i < gotData.Rows(); i++ {
							if !bytes.Equal(buf, gotData.RowBytes(i)) {
								return errors.Errorf("row %d: unexpected value", gotRows+i)
							}
						}
						gotRows += gotData.Rows()
						return nil
					},
				}
				require.NoError(t, client.Do(ctx, selectData), "select")
				require.Equal(t, data.Rows(), gotRows)
			})
		}
	}
	t.Run("LZ4", testCompression(CompressionLZ4))
	t.Run("LZ4HC", testCompression(CompressionLZ4HC))
	t.Run("ZSTD", testCompression(CompressionZSTD))
	t.Run("None", testCompression(CompressionNone))
}

// The block has more than 256 MiB of data, the limit of the server for one compressed block.
// The test does not run in parallel, so only one such block is in memory.
func TestClientCompressionLargeBlock(t *testing.T) {
	ctx := context.Background()
	value := strings.Repeat("abcdefgh", 131072) // 1 MiB
	const rows = 260

	for _, c := range []Compression{CompressionLZ4, CompressionLZ4HC, CompressionZSTD, CompressionNone} {
		t.Run(c.String(), func(t *testing.T) {
			client := ConnOpt(t, Options{
				Compression: c,
				Settings: []Setting{
					{
						Important: true,
						Key:       "network_compression_method",
						Value:     c.String(),
					},
				},
			})
			createTable := Query{
				Body: "CREATE TABLE test_table_large_block (v String) ENGINE = MergeTree ORDER BY tuple()",
			}
			require.NoError(t, client.Do(ctx, createTable), "create table")

			var data proto.ColStr
			for i := 0; i < rows; i++ {
				data.Append(value)
			}
			insertQuery := Query{
				Body: "INSERT INTO test_table_large_block VALUES",
				Input: []proto.InputColumn{
					{Name: "v", Data: &data},
				},
			}
			require.NoError(t, client.Do(ctx, insertQuery), "insert")

			var count, matching proto.ColUInt64
			selectQuery := Query{
				Body: "SELECT count() AS c, countIf(v = repeat('abcdefgh', 131072)) AS m FROM test_table_large_block",
				Result: proto.Results{
					{Name: "c", Data: &count},
					{Name: "m", Data: &matching},
				},
			}
			require.NoError(t, client.Do(ctx, selectQuery), "select")
			require.Equal(t, proto.ColUInt64{rows}, count)
			require.Equal(t, proto.ColUInt64{rows}, matching)
		})
	}
}

func TestClient_ServerLog(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := func(t *testing.T) *Client {
		return ConnOpt(t, Options{
			Settings: []Setting{
				{
					Key:       "send_logs_level",
					Value:     "trace",
					Important: true,
				},
			},
		})
	}
	t.Run("Log", func(t *testing.T) {
		t.Parallel()
		// Select single string row.
		var (
			data proto.ColStr
			logs int
		)
		qID := "expected-query-id"
		selectStr := Query{
			Body:    "SELECT 'foo' as s",
			QueryID: qID,
			OnLog: func(ctx context.Context, l Log) error {
				assert.Equal(t, qID, l.QueryID)
				return nil
			},
			OnLogs: func(ctx context.Context, events []Log) error {
				logs += len(events)
				for _, l := range events {
					t.Logf("Log: %s", l.Text)
					assert.Equal(t, qID, l.QueryID)
				}
				return nil
			},
			Result: proto.Results{
				{
					Name: "s",
					Data: &data,
				},
			},
		}
		require.NoError(t, conn(t).Do(ctx, selectStr))
		require.Equal(t, 1, data.Rows())
		require.Equal(t, "foo", data.First())
		if logs == 0 {
			t.Fatal("No log entries received")
		}
	})
}

func TestClient_ExternalData(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t.Run("Named", func(t *testing.T) {
		t.Parallel()
		var data proto.ColInt64
		selectStr := Query{
			Body:          "SELECT * FROM external",
			ExternalTable: "external",
			ExternalData: []proto.InputColumn{
				{Name: "v", Data: proto.ColInt64{1, 2, 3}},
			},
			Result: proto.Results{
				{Name: "v", Data: &data},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectStr))
		require.Equal(t, 3, data.Rows())
	})
	t.Run("Default", func(t *testing.T) {
		t.Parallel()
		var data proto.ColInt64
		selectStr := Query{
			Body: "SELECT * FROM _data",
			ExternalData: []proto.InputColumn{
				{Name: "v", Data: proto.ColInt64{1, 2, 3}},
			},
			Result: proto.Results{
				{Name: "v", Data: &data},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectStr))
		require.Equal(t, 3, data.Rows())
	})
	t.Run("More", func(t *testing.T) {
		t.Parallel()
		var data proto.ColInt64
		selectStr := Query{
			Body: "SELECT * FROM external0",
			ExternalTables: []ExternalTable{
				{Name: "external0", Data: proto.Input{
					{Name: "v", Data: proto.ColInt64{1, 2, 3}},
				}},
			},
			Result: proto.Results{
				{Name: "v", Data: &data},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectStr))
		require.Equal(t, 3, data.Rows())
	})
	t.Run("DefaultAndMore", func(t *testing.T) {
		t.Parallel()
		var data proto.ColInt64
		selectStr := Query{
			Body: "SELECT * FROM _data INNER JOIN external0 USING v",
			ExternalData: []proto.InputColumn{
				{Name: "v", Data: proto.ColInt64{1, 2, 3}},
			},
			ExternalTables: []ExternalTable{
				{Name: "external0", Data: proto.Input{
					{Name: "v", Data: proto.ColInt64{1, 2, 3}},
				}},
			},
			Result: proto.Results{
				{Name: "v", Data: &data},
			},
		}
		require.NoError(t, Conn(t).Do(ctx, selectStr))
		require.Equal(t, 3, data.Rows())
	})
}

func TestClient_ServerProfile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := Conn(t)
	var profiles int
	selectStr := Query{
		Body: "SELECT 1",
		OnProfile: func(ctx context.Context, p proto.Profile) error {
			profiles++
			return nil
		},
		Result: proto.Results{
			proto.AutoResult("1"),
		},
	}
	require.NoError(t, conn.Do(ctx, selectStr))
	t.Logf("%d profile(s)", profiles)
	if profiles == 0 {
		t.Fatal("No profiles")
	}
}

func TestClient_ServerProfileEvents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := Conn(t)
	if !conn.ServerInfo().Has(proto.FeatureProfileEvents) {
		t.Skip("Profile events not supported")
	}
	var (
		events      int
		eventsBatch int
	)
	selectStr := Query{
		Body: "SELECT 1",
		OnProfileEvent: func(ctx context.Context, p ProfileEvent) error {
			// Deprecated.
			// TODO: remove
			events++
			return nil
		},
		OnProfileEvents: func(ctx context.Context, e []ProfileEvent) error {
			eventsBatch += len(e)
			return nil
		},
		Result: proto.Results{
			proto.AutoResult("1"),
		},
	}
	require.NoError(t, conn.Do(ctx, selectStr))
	t.Logf("%d profile event(s)", events)
	if events == 0 {
		t.Fatal("No profile events")
	}
	require.Equal(t, events, eventsBatch)
}

func TestClient_Query_Bool(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := Conn(t)
	if v := conn.server.Revision; v < 54452 {
		t.Skipf("No bool support %v", v)
	}

	require.NoError(t, conn.Do(ctx, Query{
		Body: "CREATE TABLE test_table (v Bool) ENGINE = MergeTree ORDER BY tuple()",
	}), "create table")

	data := proto.ColBool{true, true, false, false, true}
	require.NoError(t, conn.Do(ctx, Query{
		Body: "INSERT INTO test_table VALUES",
		Input: []proto.InputColumn{
			{Name: "v", Data: &data},
		},
	}), "insert")

	var res proto.ColBool
	require.NoError(t, conn.Do(ctx, Query{
		Body:   "SELECT v FROM test_table",
		Result: proto.ResultColumn{Data: &res},
	}), "select")
	require.Len(t, data, 5)
	require.Equal(t, data, res)
}

func BenchmarkClient_decodeBlock(b *testing.B) {
	// Encoding block.
	buf := new(proto.Buffer)
	{
		const rows = 65535
		buf.PutString("") // no temp table
		var data proto.ColUInt64
		for i := uint64(0); i < rows; i++ {
			data.Append(i)
		}
		block := proto.Block{
			Info:    proto.BlockInfo{BucketNum: -1},
			Columns: 1,
			Rows:    rows,
		}
		input := []proto.InputColumn{
			{Name: "v", Data: data},
		}
		require.NoError(b, block.EncodeBlock(buf, proto.Version, input))
	}
	var (
		br  = bytes.NewReader(buf.Buf)
		r   = proto.NewReader(br)
		ctx = context.Background()
	)
	c := &Client{
		reader:          r,
		protocolVersion: proto.Version,
		lg:              zap.NewNop(),
	}
	opt := decodeOptions{
		Handler: func(ctx context.Context, b proto.Block) error { return nil },
		Result: proto.Results{
			{Name: "v", Data: new(proto.ColUInt64)},
		},
	}

	b.ResetTimer()
	b.SetBytes(int64(len(buf.Buf)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		br.Reset(buf.Buf)
		if err := c.decodeBlock(ctx, opt); err != nil {
			b.Fatal(err)
		}
	}
}

func discardResult() proto.Result {
	return (&proto.Results{}).Auto()
}

func TestClient_ResultsAuto(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var data proto.Results
	require.NoError(t, Conn(t).Do(ctx, Query{
		Body:   "SELECT number as a, number as b FROM system.numbers LIMIT 10",
		Result: data.Auto(),
	}), "select")

	require.Len(t, data, 2)
	require.Equal(t, 10, data.Rows())
}

func TestClient_discardResult(t *testing.T) {
	t.Parallel()
	require.NoError(t, Conn(t).Do(context.Background(), Query{
		Body:   "SELECT 1",
		Result: discardResult(),
	}), "select")
}

func TestClient_ColInfoInput(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var data proto.ColInfoInput
	require.NoError(t, Conn(t).Do(ctx, Query{
		Body:   "SELECT number as a, number as b FROM system.numbers LIMIT 0",
		Result: &data,
	}), "select")
	require.Len(t, data, 2)
}

func TestClient_OpenTelemetryInstrumentation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	conn := ConnOpt(t, Options{
		OpenTelemetryInstrumentation: true,
	})
	require.NoError(t, conn.Do(ctx, Query{
		Body:   "SELECT 1 as v",
		Result: discardResult(),
	}), "select")
}

func TestClientInsert(t *testing.T) {
	var (
		body      proto.ColStr
		name      proto.ColStr
		sevText   proto.ColEnum
		sevNumber proto.ColUInt8

		ts  = new(proto.ColDateTime64).WithPrecision(proto.PrecisionNano) // DateTime64(9)
		arr = new(proto.ColStr).Array()                                   // Array(String)
		now = time.Date(2010, 1, 1, 10, 22, 33, 345678, time.UTC)
	)

	// Append 10 rows to initial data block.
	for i := 0; i < 10; i++ {
		body.AppendBytes([]byte("Hello"))
		ts.Append(now)
		name.Append("name")
		sevText.Values = append(sevText.Values, "INFO")
		sevNumber.Append(10)
		arr.Append([]string{"foo", "bar", "baz"})
	}

	ctx := context.Background()
	conn := Conn(t)
	require.NoError(t, conn.Do(ctx, Query{
		Body: `CREATE TABLE test_table
(
    ts                DateTime64(9),
    severity_text     Enum8('INFO'=1, 'DEBUG'=2),
    severity_number   UInt8,
    body              String,
    name              String,
    arr               Array(String)
) ENGINE = MergeTree ORDER BY tuple()`,
	}))

	// Insert single data block.
	input := proto.Input{
		{Name: "ts", Data: ts},
		{Name: "severity_text", Data: &sevText},
		{Name: "severity_number", Data: sevNumber},
		{Name: "body", Data: body},
		{Name: "name", Data: name},
		{Name: "arr", Data: arr},
	}
	require.NoError(t, conn.Do(ctx, Query{
		Body: "INSERT INTO test_table VALUES",
		// Or "INSERT INTO test_table (ts, severity_text, severity_number, body, name, arr) VALUES"
		Input: input,
	}))

	// Stream data.
	var blocks int
	require.NoError(t, conn.Do(ctx, Query{
		Body:  "INSERT INTO test_table VALUES",
		Input: input,
		OnInput: func(ctx context.Context) error {
			// On OnInput call, you should fill the input data.
			//
			// NB: You should reset the input columns, they are
			// not reset automatically.
			//
			// That is, we are re-using the same input columns and
			// if we will return nil without doing anything, data will be
			// just duplicated.

			input.Reset() // calls "Reset" on each column

			if blocks >= 10 {
				// Stop streaming.
				//
				// This will also write tailing input data if any,
				// but we just reset the input, so it is currently blank.
				return io.EOF
			}

			// Append new values:
			for i := 0; i < 10; i++ {
				body.AppendBytes([]byte("Hello"))
				ts.Append(now)
				name.Append("name")
				sevText.Values = append(sevText.Values, "INFO")
				sevNumber.Append(10)
				arr.Append([]string{"foo", "bar", "baz"})
			}

			blocks++

			return nil
		},
	}))
}

type recordingDialer struct {
	dialer    net.Dialer
	mux       sync.Mutex
	lastWrite []byte
}

func (d *recordingDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := d.dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	return &recordingConn{Conn: conn, dialer: d}, nil
}

func (d *recordingDialer) LastWrite() []byte {
	d.mux.Lock()
	defer d.mux.Unlock()
	return append([]byte(nil), d.lastWrite...)
}

type recordingConn struct {
	net.Conn
	dialer *recordingDialer
}

func (c *recordingConn) Write(p []byte) (int, error) {
	c.dialer.mux.Lock()
	c.dialer.lastWrite = append(c.dialer.lastWrite[:0], p...)
	c.dialer.mux.Unlock()
	return c.Conn.Write(p)
}

func TestClientQueryCancellation(t *testing.T) {
	ctx := context.Background()
	c, err := Dial(ctx, testServer(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.Ping(ctx))

	ctx, cancel := context.WithCancel(context.Background())

	// Performing query cancellation.
	var (
		rows int
		data proto.ColUInt64
	)
	require.Error(t, c.Do(ctx, Query{
		Body:   fmt.Sprintf("SELECT number as v FROM system.numbers LIMIT %d", 2_500_000),
		Result: proto.Results{{Name: "v", Data: &data}},
		OnResult: func(_ context.Context, block proto.Block) error {
			rows += block.Rows
			if rows >= 500_000 {
				t.Log("Canceling query")
				cancel()
			}
			return nil
		},
	}))

	// Connection should be closed after query cancellation.
	require.True(t, c.IsClosed())
}

func TestClientCancelQueryPacket(t *testing.T) {
	ctx := context.Background()
	opt := testServer(t)
	if opt.TLS != nil {
		t.Skip("cannot inspect the cancel packet on a TLS connection")
	}
	dialer := &recordingDialer{}
	opt.Dialer = dialer
	c, err := Dial(ctx, opt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.Ping(ctx))

	queryID := "ch-go-cancel-" + uuid.NewString()
	qctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()

	var res proto.ColUInt8
	require.Error(t, c.Do(qctx, Query{
		Body:    "SELECT sleep(2)",
		QueryID: queryID,
		Result:  proto.Results{{Name: "sleep(2)", Data: &res}},
	}))
	require.True(t, c.IsClosed())
	require.Equal(t, []byte{byte(proto.ClientCodeCancel)}, dialer.LastWrite())
}

type queryErrorConn struct {
	net.Conn
	reader      io.Reader
	writeErr    error
	readStarted chan struct{}
	readOnce    sync.Once
	abort       <-chan struct{}
}

func (c *queryErrorConn) Write(p []byte) (int, error) {
	if c.writeErr == nil {
		return len(p), nil
	}
	select {
	case <-c.readStarted:
	case <-c.abort:
	}
	return 0, c.writeErr
}

func (c *queryErrorConn) Read(p []byte) (int, error) {
	if c.readStarted != nil {
		c.readOnce.Do(func() { close(c.readStarted) })
	}
	return c.reader.Read(p)
}

func TestClientDoClosesOnTransportError(t *testing.T) {
	for _, tt := range []struct {
		name     string
		reader   io.Reader
		writeErr error
		wantErr  error
	}{
		{name: "read", reader: iotest.ErrReader(io.ErrUnexpectedEOF), wantErr: io.ErrUnexpectedEOF},
		{name: "write", writeErr: io.ErrShortWrite, wantErr: io.ErrShortWrite},
		{name: "protocol", reader: bytes.NewReader([]byte{0xff, 0x01})},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			clientConn, peer := net.Pipe()
			t.Cleanup(func() { require.NoError(t, clientConn.Close()) })
			t.Cleanup(func() { require.NoError(t, peer.Close()) })
			require.NoError(t, peer.SetReadDeadline(time.Now().Add(10*time.Second)))
			conn := &queryErrorConn{Conn: clientConn, reader: tt.reader, writeErr: tt.writeErr, abort: ctx.Done()}
			if conn.reader == nil {
				conn.reader = clientConn
				conn.readStarted = make(chan struct{})
			}
			c := &Client{
				lg:              zap.NewNop(),
				conn:            conn,
				writer:          proto.NewWriter(conn, new(proto.Buffer)),
				reader:          proto.NewReader(conn),
				protocolVersion: proto.Version,
				compression:     proto.CompressionDisabled,
			}

			done := make(chan error, 1)
			go func() { done <- c.Do(ctx, Query{Body: "SELECT 1"}) }()
			select {
			case err := <-done:
				if tt.wantErr != nil {
					require.ErrorIs(t, err, tt.wantErr)
				} else {
					require.Error(t, err)
				}
			case <-time.After(5 * time.Second):
				cancel()
				if err := c.Close(); err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("close client during cleanup: %v", err)
				}
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("query goroutine did not stop during cleanup")
				}
				t.Fatal("Do did not return after transport failure")
			}
			require.True(t, c.IsClosed())
			_, err := peer.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF, "underlying connection must be closed")
		})
	}
}

type notifyWriteConn struct {
	net.Conn
	started chan struct{}
	once    sync.Once
}

func (c *notifyWriteConn) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.started) })
	return c.Conn.Write(p)
}

func TestClientDoClosesDuringWrite(t *testing.T) {
	for _, cause := range []string{"exception", "callback", "cancellation"} {
		t.Run(cause, func(t *testing.T) {
			clientConn, peer := net.Pipe()
			t.Cleanup(func() { require.NoError(t, clientConn.Close()) })
			t.Cleanup(func() { require.NoError(t, peer.Close()) })
			require.NoError(t, peer.SetReadDeadline(time.Now().Add(10*time.Second)))
			conn := &notifyWriteConn{Conn: clientConn, started: make(chan struct{})}
			c := &Client{
				lg:              zap.NewNop(),
				conn:            conn,
				writer:          proto.NewWriter(conn, new(proto.Buffer)),
				reader:          proto.NewReader(conn),
				protocolVersion: proto.Version,
				compression:     proto.CompressionDisabled,
			}
			var b proto.Buffer
			callbackErr := &Exception{Code: proto.ErrUnknownTable, Name: "UNKNOWN_TABLE"}
			query := Query{Body: "SELECT * FROM missing_table"}
			switch cause {
			case "exception":
				proto.ServerCodeException.Encode(&b)
				ex := proto.Exception{Code: proto.ErrUnknownTable, Name: "UNKNOWN_TABLE"}
				ex.EncodeAware(&b, proto.Version)
			case "callback":
				proto.ServerCodeProgress.Encode(&b)
				proto.Progress{}.EncodeAware(&b, proto.Version)
				query.OnProgress = func(context.Context, proto.Progress) error { return callbackErr }
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			peerDone := make(chan error, 1)
			go func() {
				select {
				case <-conn.started:
				case <-ctx.Done():
					peerDone <- ctx.Err()
					return
				}
				if cause == "cancellation" {
					cancel()
					peerDone <- nil
					return
				}
				_, err := peer.Write(b.Buf)
				peerDone <- err
			}()

			done := make(chan error, 1)
			go func() { done <- c.Do(ctx, query) }()
			select {
			case err := <-done:
				switch cause {
				case "exception":
					require.True(t, IsErr(err, proto.ErrUnknownTable), "interrupted query: got %v, want UNKNOWN_TABLE", err)
				case "callback":
					require.ErrorIs(t, err, callbackErr)
				case "cancellation":
					require.ErrorIs(t, err, context.Canceled)
				}
			case <-time.After(5 * time.Second):
				cancel()
				if err := c.Close(); err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("close client during cleanup: %v", err)
				}
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("query goroutine did not stop during cleanup")
				}
				t.Fatal("Do did not interrupt Write after", cause)
			}
			select {
			case err := <-peerDone:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("peer goroutine did not stop")
			}
			require.True(t, c.IsClosed())
			_, err := peer.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF, "incomplete query write must close the connection")
		})
	}
}

type blockedInputColumn struct {
	proto.ColUInt64
	encoded      chan struct{}
	queryContext <-chan context.Context
	abort        <-chan struct{}
}

func (c *blockedInputColumn) WriteColumn(w *proto.Writer) {
	c.ColUInt64.WriteColumn(w)
	close(c.encoded)
	select {
	case ctx := <-c.queryContext:
		select {
		case <-ctx.Done():
		case <-c.abort:
		}
	case <-c.abort:
	}
}

func TestClientDoClosesOnExceptionWithBufferedInput(t *testing.T) {
	clientConn, peer := net.Pipe()
	t.Cleanup(func() { require.NoError(t, clientConn.Close()) })
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(10*time.Second)))
	var b proto.Buffer
	proto.ServerCodeProgress.Encode(&b)
	proto.Progress{}.EncodeAware(&b, proto.Version)
	proto.ServerCodeException.Encode(&b)
	ex := proto.Exception{Code: proto.ErrUnknownTable, Name: "UNKNOWN_TABLE"}
	ex.EncodeAware(&b, proto.Version)
	conn := &queryErrorConn{Conn: clientConn, reader: bytes.NewReader(b.Buf)}
	c := &Client{
		lg:              zap.NewNop(),
		conn:            conn,
		writer:          proto.NewWriter(conn, new(proto.Buffer)),
		reader:          proto.NewReader(conn),
		protocolVersion: proto.Version,
		compression:     proto.CompressionDisabled,
	}
	queryContext := make(chan context.Context, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	input := &blockedInputColumn{
		ColUInt64:    proto.ColUInt64{1},
		encoded:      make(chan struct{}),
		queryContext: queryContext,
		abort:        ctx.Done(),
	}
	done := make(chan error, 1)
	go func() {
		done <- c.Do(ctx, Query{
			Body:   "INSERT INTO missing_table VALUES",
			Input:  proto.Input{{Name: "v", Data: input}},
			Result: discardResult(),
			OnProgress: func(ctx context.Context, _ proto.Progress) error {
				select {
				case <-input.encoded:
				case <-ctx.Done():
					return ctx.Err()
				}
				queryContext <- ctx
				return nil
			},
		})
	}()

	select {
	case err := <-done:
		require.True(t, IsErr(err, proto.ErrUnknownTable), "buffered-input query: got %v, want UNKNOWN_TABLE", err)
	case <-time.After(5 * time.Second):
		cancel()
		if err := c.Close(); err != nil && !errors.Is(err, ErrClosed) {
			t.Errorf("close client during cleanup: %v", err)
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("query goroutine did not stop during cleanup")
		}
		t.Fatal("Do did not finish buffered input after server exception")
	}
	require.True(t, c.IsClosed(), "buffered input must not leak into a subsequent query")
	_, err := peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
}

func TestClientDoClosesWhenColumnInfoIsMissing(t *testing.T) {
	for _, tt := range []struct {
		name string
		body string
	}{
		{name: "rejected_insert", body: "INSERT INTO missing_table (v) VALUES"},
		{name: "ended_without_input", body: "SET max_threads = 1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := Conn(t)
			values := proto.ColUInt64{1}

			err := c.Do(t.Context(), Query{
				Body:  tt.body,
				Input: proto.Input{{Name: "v", Data: &values}},
			})

			require.Error(t, err)
			if tt.name == "rejected_insert" {
				require.True(t, IsErr(err, proto.ErrUnknownTable), "insert error: got %v, want UNKNOWN_TABLE", err)
			} else {
				require.ErrorContains(t, err, "query ended before input was sent")
			}
			require.True(t, c.IsClosed(), "an incomplete input stream must not be reused")
		})
	}
}

// delayedWriteConn pauses completion after the transport has accepted the first write.
// A cancellation deadline releases the pending operation without undoing that write.
type delayedWriteConn struct {
	net.Conn
	once        sync.Once
	releaseOnce sync.Once
	release     chan struct{}
}

func (c *delayedWriteConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if err == nil {
		c.once.Do(func() { <-c.release })
	}
	return n, err
}

func (c *delayedWriteConn) SetWriteDeadline(deadline time.Time) error {
	err := c.Conn.SetWriteDeadline(deadline)
	if !deadline.IsZero() && !deadline.After(time.Now()) {
		c.releaseOnce.Do(func() { close(c.release) })
	}
	return err
}

func (c *delayedWriteConn) Close() error {
	c.releaseOnce.Do(func() { close(c.release) })
	return c.Conn.Close()
}

func TestClientDoReusesConnectionAfterExceptionDuringWriteCompletion(t *testing.T) {
	c := Conn(t)
	conn := &delayedWriteConn{Conn: c.conn, release: make(chan struct{})}
	c.conn = conn
	c.writer = proto.NewWriter(conn, new(proto.Buffer))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Do(ctx, Query{Body: "SELECT 错误 as w"}) }()

	select {
	case err := <-done:
		require.True(t, IsErr(err, proto.ErrSyntaxError), "query error: got %v, want SYNTAX_ERROR", err)
	case <-time.After(5 * time.Second):
		cancel()
		if err := c.Close(); err != nil {
			t.Errorf("close client during cleanup: %v", err)
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("query goroutine did not stop during cleanup")
		}
		t.Fatal("Do did not finish after server exception")
	}

	require.False(t, c.IsClosed(), "a successful write must allow reuse after a server exception")
	require.NoError(t, c.Do(t.Context(), Query{Body: "SELECT 1", Result: discardResult()}))
}

func TestClient_querySettings(t *testing.T) {
	t.Parallel()
	c := &Client{
		settings: []Setting{
			{Key: "max_threads", Value: "4", Important: true},
			{Key: "custom_global", Value: "g", Custom: true},
		},
	}
	got := c.querySettings(Query{
		Settings: []Setting{
			{Key: "max_block_size", Value: "1024"},
			{Key: "custom_query", Value: "q", Custom: true},
			{Key: "custom_query_important", Value: "qi", Important: true, Custom: true},
		},
	})
	require.Equal(t, []proto.Setting{
		{Key: "max_threads", Value: "4", Important: true},
		{Key: "custom_global", Value: "g", Custom: true},
		{Key: "max_block_size", Value: "1024"},
		{Key: "custom_query", Value: "q", Custom: true},
		{Key: "custom_query_important", Value: "qi", Important: true, Custom: true},
	}, got)
}

// TestQBitWireParity verifies ch-go's QBit bit-plane transpose is byte-identical
// to ClickHouse's, including the byte-group reversal within multi-byte planes
// (dimension > 8).
func TestQBitWireParity(t *testing.T) {
	conn := Conn(t)

	// QBit is Beta (default-on) since 26.1; absent before 25.10.
	if v := conn.ServerInfo(); v.Major < 26 || (v.Major == 26 && v.Minor < 1) {
		t.Skipf("QBit unsupported on %d.%d", v.Major, v.Minor)
	}

	// Span single-byte (<=8) and multi-byte planes with various trailing remainders.
	for _, n := range []int{8, 9, 16, 17, 100, 257} {
		t.Run(fmt.Sprintf("Float32_dim%d", n), func(t *testing.T) {
			vec := make([]float32, n)
			parts := make([]string, len(vec))
			for i := range vec {
				vec[i] = float32(i-n/2) + 0.5
				parts[i] = strconv.FormatFloat(float64(vec[i]), 'g', -1, 32)
			}
			floatArrayLiteral := "[" + strings.Join(parts, ",") + "]"

			// ch-go encodes the vector.
			goCol, err := proto.NewColQBit(proto.ColumnTypeFloat32, n)
			require.NoError(t, err)
			require.NoError(t, goCol.Append(vec))

			// ClickHouse encodes the same vector; received as raw planes over native.
			chCol, err := proto.NewColQBit(proto.ColumnTypeFloat32, n)
			require.NoError(t, err)
			require.NoError(t, conn.Do(t.Context(), Query{
				Body:   fmt.Sprintf("SELECT CAST(%s AS QBit(Float32, %d)) AS v", floatArrayLiteral, n),
				Result: proto.Results{{Name: "v", Data: chCol}},
			}))
			require.Equal(t, 1, chCol.Rows())

			// Bit-planes must be byte-identical on the wire.
			var goBuf, chBuf proto.Buffer
			goCol.EncodeColumn(&goBuf)
			chCol.EncodeColumn(&chBuf)
			require.Equal(t, chBuf.Buf, goBuf.Buf, "ch-go encoding differs from ClickHouse")

			// ch-go decodes ClickHouse-produced planes back to the original vector.
			assert.Equal(t, vec, chCol.Row(0))
		})
	}
}
