//go:build go1.27

package proto_test

import (
	"fmt"

	"github.com/ClickHouse/ch-go/proto"
)

func ExampleColVariant_Add() {
	var v proto.ColVariant

	ints := v.Add(new(proto.ColInt64))
	strs := v.Add(new(proto.ColStr))

	ints.Append(42)
	strs.Append("foo")

	fmt.Println(v.Type(), ints.D, strs.D, v.Rows())

	// Output:
	// Variant(Int64, String) 0 1 2
}
