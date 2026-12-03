package compress

import (
	"bytes"
	"io"
	"math/rand"
	"os"
	"strings"
	"testing"

	"github.com/go-faster/city"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/internal/gold"
)

func TestMain(m *testing.M) {
	// Explicitly registering flags for golden files.
	gold.Init()

	os.Exit(m.Run())
}

func TestCompress(t *testing.T) {
	data := []byte(strings.Repeat("Hello!\n", 25))
	gold.Bytes(t, data, "data_raw")

	for i := range MethodValues() {
		m := MethodValues()[i]
		t.Run(m.String(), func(t *testing.T) {
			w := NewWriter(LevelZero, m)
			require.NoError(t, w.Compress(data))

			gold.Bytes(t, w.Data, "data_compressed_"+strings.ToLower(m.String()))

			br := bytes.NewReader(nil)
			r := NewReader(br)
			out := make([]byte, len(data))

			for i := 0; i < 10; i++ {
				br.Reset(w.Data)
				_, err := io.ReadFull(r, out)
				require.NoError(t, err)
				require.Equal(t, data, out)
			}

			t.Run("NoShortRead", func(t *testing.T) {
				for i := 0; i < len(w.Data); i++ {
					b := w.Data[:i]
					r := NewReader(bytes.NewReader(b))
					_, err := io.ReadFull(r, out)
					require.Error(t, err)
				}
			})
			t.Run("CheckHash", func(t *testing.T) {
				// Corrupt bytes of data or checksum.
				var ref city.U128
				for i := 0; i < len(w.Data); i++ {
					b := append([]byte{}, w.Data...) // clone
					b[i]++
					r := NewReader(bytes.NewReader(b))
					_, err := io.ReadFull(r, out)
					require.Error(t, err)
					if i > headerSize {
						var badData *CorruptedDataErr
						require.ErrorAs(t, err, &badData)
						if ref.High == 0 && ref.Low == 0 {
							// Pick first reference.
							ref = badData.Reference
						}
						require.Equal(t, FormatU128(ref), FormatU128(badData.Reference))
						require.Equal(t, ref, badData.Reference)
					}
				}
			})
		})
	}
}

func TestReaderWriterBufferReuse(t *testing.T) {
	// Exercise resize paths: large -> small -> large, and repeated reuse.
	sizes := []int{0, 1, 3, 1024, 64 * 1024, 7, 300 * 1024, 16}
	for _, m := range MethodValues() {
		m := m
		t.Run(m.String(), func(t *testing.T) {
			w := NewWriter(LevelZero, m)
			r := NewReader(bytes.NewReader(nil))
			for _, n := range sizes {
				data := make([]byte, n)
				for i := range data {
					data[i] = byte(i*31 + n)
				}
				require.NoError(t, w.Compress(data))
				got := make([]byte, n)
				br := bytes.NewReader(w.Data)
				r.reader = br
				r.pos = int64(len(r.data)) // force readBlock
				_, err := io.ReadFull(r, got)
				require.NoError(t, err)
				require.Equal(t, data, got)
			}
		})
	}
}

func TestReaderNoStaleDataAfterError(t *testing.T) {
	data := bytes.Repeat([]byte("12345678"), 64)
	for _, m := range MethodValues() {
		m := m
		t.Run(m.String(), func(t *testing.T) {
			w := NewWriter(LevelZero, m)
			require.NoError(t, w.Compress(data))

			// One valid block followed by a truncated header.
			stream := append(append([]byte{}, w.Data...), w.Data[:headerSize-1]...)

			r := NewReader(bytes.NewReader(stream))
			got := make([]byte, len(data))
			_, err := io.ReadFull(r, got)
			require.NoError(t, err)
			require.Equal(t, data, got)

			// readBlock fails on the truncated header. A retry must keep
			// reporting the error instead of replaying the previous block.
			for i := 0; i < 2; i++ {
				n, err := r.Read(got)
				require.Error(t, err)
				require.Zero(t, n)
			}
		})
	}
}

func BenchmarkWriter_Compress(b *testing.B) {
	// Highly compressible data.
	data := bytes.Repeat([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, 1800)

	for i := range MethodValues() {
		m := MethodValues()[i]
		b.Run(m.String(), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))

			w := NewWriter(LevelZero, m)

			// First round to warmup.
			if err := w.Compress(data); err != nil {
				b.Fatal(err)
			}

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := w.Compress(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func randData(n int) []byte {
	s := rand.NewSource(10)
	r := rand.New(s)
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		panic(err)
	}
	return buf
}

func growingBlocks() [][]byte {
	blocks := make([][]byte, 0, 100)
	for i := 0; i < 100; i++ {
		blocks = append(blocks, randData((100+200*i)*16))
	}
	return blocks
}

func BenchmarkWriter_GrowingBlocks(b *testing.B) {
	blocks := growingBlocks()
	var total int
	for _, block := range blocks {
		total += len(block)
	}

	for _, m := range MethodValues() {
		m := m
		b.Run(m.String(), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(total))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				// Fresh writer per operation to exercise buffer growth.
				w := NewWriter(LevelZero, m)
				for _, block := range blocks {
					if err := w.Compress(block); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkReader_GrowingBlocks(b *testing.B) {
	blocks := growingBlocks()

	for _, m := range MethodValues() {
		m := m
		b.Run(m.String(), func(b *testing.B) {
			w := NewWriter(LevelZero, m)
			var (
				stream []byte
				total  int
			)
			out := make([][]byte, len(blocks))
			for i, block := range blocks {
				if err := w.Compress(block); err != nil {
					b.Fatal(err)
				}
				stream = append(stream, w.Data...)
				out[i] = make([]byte, len(block))
				total += len(block)
			}

			b.ReportAllocs()
			b.SetBytes(int64(total))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r := NewReader(bytes.NewReader(stream))
				for j := range blocks {
					if _, err := io.ReadFull(r, out[j]); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkReader_Read(b *testing.B) {
	// Not compressible data.
	data := randData(1024 * 20)

	for i := range MethodValues() {
		m := MethodValues()[i]
		b.Run(m.String(), func(b *testing.B) {
			w := NewWriter(LevelZero, m)
			if err := w.Compress(data); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(len(w.Data)))

			out := make([]byte, len(data))

			br := bytes.NewReader(nil)
			r := NewReader(br)

			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				br.Reset(w.Data)
				if _, err := io.ReadFull(r, out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
