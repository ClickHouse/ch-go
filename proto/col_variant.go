package proto

import (
	"github.com/go-faster/errors"
)

type (
	// VariantDiscr is discriminator of ColVariant row: index in Elements, or VariantNull.
	VariantDiscr uint8

	// ColVariant is Variant(T1, T2, ...) column.
	//
	// Values are stored sparsely: Elements[d] holds only rows of variant d,
	// RowOffset(i) is position of row i in Elements[Row(i)].
	ColVariant struct {
		// Elements sorted by Type() and unique, as ClickHouse orders them.
		Elements []Column

		discr   ColUInt8
		offsets []int // row -> index in Elements[discr[row]], -1 for NULL
		counts  []int // rows per element
	}

	// VariantElement is typed access to element D of ColVariant V.
	VariantElement[T any] struct {
		Data ColumnOf[T]
		D    VariantDiscr
		V    *ColVariant
	}
)

const VariantNull VariantDiscr = 255

const (
	maxVariants = 255

	variantModeBasic uint64 = 0 // compact mode is used in MergeTree parts only
)

// Compile-time assertions for ColVariant.
var (
	_ ColInput               = (*ColVariant)(nil)
	_ ColResult              = (*ColVariant)(nil)
	_ Column                 = (*ColVariant)(nil)
	_ ColumnOf[VariantDiscr] = (*ColVariant)(nil)
	_ StateEncoder           = (*ColVariant)(nil)
	_ StateDecoder           = (*ColVariant)(nil)
	_ Inferable              = (*ColVariant)(nil)
	_ Preparable             = (*ColVariant)(nil)
)

func (c *ColVariant) Type() ColumnType {
	b := make([]byte, 0, 64)

	b = append(b, ColumnTypeVariant...)
	b = append(b, '(')

	for i, e := range c.Elements {
		if i > 0 {
			b = append(b, ", "...)
		}

		b = append(b, e.Type()...)
	}

	b = append(b, ')')

	return ColumnType(b)
}

func (c *ColVariant) Rows() int { return c.discr.Rows() }

// Append appends row of variant d. Value itself goes to Elements[d].
// Discriminator out of Elements is reported by Prepare.
func (c *ColVariant) Append(d VariantDiscr) {
	if d == VariantNull {
		c.offsets = append(c.offsets, -1)
		c.discr.Append(uint8(d))

		return
	}

	c.ensureCountsSize(int(d) + 1)

	c.discr.Append(uint8(d))
	c.offsets = append(c.offsets, c.counts[d])
	c.counts[d]++
}

func (c *ColVariant) AppendArr(ds []VariantDiscr) {
	for _, d := range ds {
		c.Append(d)
	}
}

// Row returns discriminator of row i.
func (c *ColVariant) Row(i int) VariantDiscr { return VariantDiscr(c.discr[i]) }

// RowOffset returns index of row i in Elements[Row(i)], -1 for NULL.
func (c *ColVariant) RowOffset(i int) int { return c.offsets[i] }

func (c *ColVariant) Array() *ColArr[VariantDiscr] {
	return &ColArr[VariantDiscr]{
		Data: c,
	}
}

func (c *ColVariant) Reset() {
	c.discr.Reset()
	c.offsets = c.offsets[:0]
	c.counts = c.counts[:0]

	for _, e := range c.Elements {
		e.Reset()
	}
}

func (c *ColVariant) EncodeState(b *Buffer) {
	b.PutUInt64(variantModeBasic)

	for _, e := range c.Elements {
		if s, ok := e.(StateEncoder); ok {
			s.EncodeState(b)
		}
	}
}

func (c *ColVariant) DecodeState(r *Reader) error {
	mode, err := r.UInt64()
	if err != nil {
		return errors.Wrap(err, "discriminators mode")
	}

	if mode != variantModeBasic {
		return errors.Errorf("unsupported discriminators mode %d", mode)
	}

	for i, e := range c.Elements {
		s, ok := e.(StateDecoder)
		if !ok {
			continue
		}

		if err := s.DecodeState(r); err != nil {
			return errors.Wrapf(err, "[%d]", i)
		}
	}

	return nil
}

// Infer infers Elements positionally.
func (c *ColVariant) Infer(t ColumnType) error {
	elem := t.Elem()

	n := 0
	for st := 0; st < len(elem); n++ {
		_, st = nextElem(elem, st)
	}

	if n != len(c.Elements) {
		return errors.Errorf("%q has %d variants, got %d elements", t, n, len(c.Elements))
	}

	st := 0

	for i, e := range c.Elements {
		var want ColumnType

		want, st = nextElem(elem, st)

		if v, ok := e.(Inferable); ok {
			if err := v.Infer(want); err != nil {
				return errors.Wrapf(err, "[%d] %s", i, want)
			}
		}

		if et := e.Type(); want.Conflicts(et) {
			return errors.Errorf("[%d]: %s expected, got %s", i, want, et)
		}
	}

	return nil
}

// Prepare checks Elements are sorted and unique, and each has values for all
// its rows.
func (c *ColVariant) Prepare() error {
	if len(c.Elements) > maxVariants {
		return errors.Errorf("%d variants exceed maximum of %d", len(c.Elements), maxVariants)
	}

	c.ensureCountsSize(len(c.Elements))

	for d := len(c.Elements); d < len(c.counts); d++ {
		if c.counts[d] != 0 {
			return errors.Errorf("discriminator %d of %d variants", d, len(c.Elements))
		}
	}

	var prev ColumnType

	for i, e := range c.Elements {
		if v, ok := e.(Preparable); ok {
			if err := v.Prepare(); err != nil {
				return errors.Wrapf(err, "[%d]", i)
			}
		}

		et := e.Type()

		if i > 0 && prev >= et {
			return errors.Errorf("[%d] %s after %s: elements must be sorted by type and unique", i, et, prev)
		}

		if c.counts[i] != e.Rows() {
			return errors.Errorf("[%d] %s: %d rows for %d discriminators", i, et, e.Rows(), c.counts[i])
		}

		prev = et
	}

	return nil
}

func (c *ColVariant) EncodeColumn(b *Buffer) {
	c.discr.EncodeColumn(b)

	for _, e := range c.Elements {
		e.EncodeColumn(b)
	}
}

func (c *ColVariant) WriteColumn(w *Writer) {
	c.discr.WriteColumn(w)

	for _, e := range c.Elements {
		e.WriteColumn(w)
	}
}

func (c *ColVariant) DecodeColumn(r *Reader, rows int) error {
	c.Reset() // elements may append on decode

	if rows == 0 {
		return nil
	}

	if err := c.discr.DecodeColumn(r, rows); err != nil {
		return errors.Wrap(err, "discriminators")
	}

	for _, d := range c.discr {
		if VariantDiscr(d) != VariantNull && int(d) >= len(c.Elements) {
			c.discr.Reset()

			return errors.Errorf("discriminator %d of %d variants", d, len(c.Elements))
		}
	}

	c.ensureCountsSize(len(c.Elements))

	for _, d := range c.discr {
		if VariantDiscr(d) == VariantNull {
			c.offsets = append(c.offsets, -1)
			continue
		}

		c.offsets = append(c.offsets, c.counts[d])
		c.counts[d]++
	}

	for i, e := range c.Elements {
		if err := e.DecodeColumn(r, c.counts[i]); err != nil {
			return errors.Wrapf(err, "[%d]", i)
		}
	}

	return nil
}

// AddVariant appends col to v.Elements and returns typed access to it.
// Elements must be added sorted by Type(), as ClickHouse orders them.
func AddVariant[T any](v *ColVariant, col ColumnOf[T]) VariantElement[T] {
	v.Elements = append(v.Elements, col)

	return VariantElement[T]{
		Data: col,
		D:    VariantDiscr(len(v.Elements) - 1),
		V:    v,
	}
}

// Append appends x to Data and its row to V.
func (e VariantElement[T]) Append(x T) {
	e.V.Append(e.D)
	e.Data.Append(x)
}

func (e VariantElement[T]) AppendArr(xs []T) {
	for range xs {
		e.V.Append(e.D)
	}

	e.Data.AppendArr(xs)
}

// Row returns value of V row i. Panics if row i is of another element.
func (e VariantElement[T]) Row(i int) T {
	if d := e.V.Row(i); d != e.D {
		panic(d)
	}

	return e.Data.Row(e.V.RowOffset(i))
}

func (c *ColVariant) ensureCountsSize(n int) {
	if len(c.counts) < n {
		c.counts = append(c.counts, make([]int, n-len(c.counts))...)
	}
}
