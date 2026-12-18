package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColEnumReuse(t *testing.T) {
	t.Run("ResetReleasesValues", func(t *testing.T) {
		col := new(ColEnum)

		col.AppendArr([]string{"foo", "bar"})
		values := col.Values
		col.Reset()

		require.Empty(t, col.Values)
		require.Equal(t, []string{"", ""}, values)
	})
}
