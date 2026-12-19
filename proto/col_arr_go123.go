//go:build go1.23

package proto

import "iter"

// RowRange returns a [iter.Seq] iterator over i-th row.
func (c ColArr[T]) RowRange(i int) iter.Seq[T] {
	start, end := c.RowBounds(i)

	return func(yield func(T) bool) {
		for idx := start; idx < end; idx++ {
			if !yield(c.Data.Row(idx)) {
				return
			}
		}
	}
}

// RowRange2 returns a [iter.Seq2] iterator over i-th row, yielding index of
// each element in Data with its value. The index addresses sibling columns,
// e.g. elements of Array(Variant(...)).
func (c ColArr[T]) RowRange2(i int) iter.Seq2[int, T] {
	start, end := c.RowBounds(i)

	return func(yield func(int, T) bool) {
		for idx := start; idx < end; idx++ {
			if !yield(idx, c.Data.Row(idx)) {
				return
			}
		}
	}
}
