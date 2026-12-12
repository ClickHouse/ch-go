package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColDateTime64_Infer(t *testing.T) {
	t.Run("NoPrecision", func(t *testing.T) {
		// The server reads a bare DateTime64 as DateTime64(3).
		var c ColDateTime64
		require.NoError(t, c.Infer(ColumnTypeDateTime64))
		require.True(t, c.PrecisionSet)
		require.Equal(t, PrecisionMilli, c.Precision)
		require.Nil(t, c.Location)
		require.Equal(t, ColumnTypeDateTime64.Sub("3"), c.Type())
	})
	t.Run("Precision", func(t *testing.T) {
		var c ColDateTime64
		require.NoError(t, c.Infer(ColumnTypeDateTime64.Sub("6")))
		require.True(t, c.PrecisionSet)
		require.Equal(t, PrecisionMicro, c.Precision)
	})
	t.Run("PrecisionAndLocation", func(t *testing.T) {
		var c ColDateTime64
		require.NoError(t, c.Infer(ColumnTypeDateTime64.Sub("9", "'UTC'")))
		require.Equal(t, PrecisionNano, c.Precision)
		require.NotNil(t, c.Location)
		require.Equal(t, "UTC", c.Location.String())
	})
	t.Run("InvalidPrecision", func(t *testing.T) {
		var c ColDateTime64
		require.Error(t, c.Infer(ColumnTypeDateTime64.Sub("10")))
		require.Error(t, c.Infer(ColumnTypeDateTime64.Sub("x")))
	})
}

func TestColAuto_InferDateTime64NoPrecision(t *testing.T) {
	for _, columnType := range []ColumnType{
		ColumnTypeDateTime64,
		ColumnTypeNullable.Sub(ColumnTypeDateTime64),
		ColumnTypeArray.Sub(ColumnTypeDateTime64),
	} {
		t.Run(columnType.String(), func(t *testing.T) {
			r := AutoResult("foo")
			require.NoError(t, r.Data.(Inferable).Infer(columnType))
			require.Equal(t, columnType, r.Data.Type())
		})
	}
}
