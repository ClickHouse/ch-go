package compress

import (
	"bytes"
	"io"
	"testing"

	"github.com/go-faster/city"
	"github.com/stretchr/testify/require"
)

func TestFormatU128(t *testing.T) {
	v := city.CH128([]byte("Moscow"))
	require.Equal(t, "6ddf3eeebf17df2e559d40c605f3ae22", FormatU128(v))
}

func TestReaderBlockBoundaries(t *testing.T) {
	w := NewWriter(LevelZero, LZ4)
	payload := bytes.Repeat([]byte("a"), 40)
	require.NoError(t, w.Compress(payload))
	block := w.Data
	for _, tc := range []struct {
		name string
		cut  int
		want error
	}{
		{"boundary", 0, io.EOF},
		{"partial header", headerSize - 1, io.ErrUnexpectedEOF},
		{"complete header", headerSize, io.ErrUnexpectedEOF},
		{"partial body", headerSize + 1, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := NewReader(io.MultiReader(bytes.NewReader(block), bytes.NewReader(block[:tc.cut])))
			got := make([]byte, len(payload))
			_, err := io.ReadFull(reader, got)
			require.NoError(t, err)
			require.Equal(t, payload, got)
			_, err = reader.Read(got)
			if tc.want == io.EOF {
				require.Equal(t, io.EOF, err)
				n, err := reader.Read(got)
				require.Zero(t, n)
				require.Equal(t, io.EOF, err)
			} else {
				require.ErrorIs(t, err, tc.want)
			}
		})
	}
	reader := NewReader(bytes.NewReader(block))
	n, err := io.ReadFull(reader, make([]byte, len(payload)+1))
	require.Equal(t, len(payload), n)
	require.Equal(t, io.ErrUnexpectedEOF, err)
}
