//go:build go1.27

package proto

// Add appends col to Elements and returns typed access to it.
// Elements must be added in ClickHouse order, see ColVariant.Elements.
func (c *ColVariant) Add[T any](col ColumnOf[T]) VariantElement[T] {
	return AddVariant(c, col)
}
