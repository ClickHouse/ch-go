package proto_test

import (
	"bytes"
	"fmt"

	"github.com/ClickHouse/ch-go/proto"
)

func ExampleColVariant() {
	var v proto.ColVariant

	// Elements must be added in ClickHouse order: sorted by type name.
	ints := proto.AddVariant(&v, new(proto.ColInt64))
	strs := proto.AddVariant(&v, new(proto.ColStr))

	ints.Append(42)
	strs.Append("foo")
	v.Append(proto.VariantNull)
	ints.Append(100)

	fmt.Println(v.Type())

	for i := range v.Rows() {
		switch v.Row(i) {
		case ints.D:
			fmt.Println("int", ints.Row(i))
		case strs.D:
			fmt.Println("str", strs.Row(i))
		case proto.VariantNull:
			fmt.Println("NULL")
		}
	}

	// Output:
	// Variant(Int64, String)
	// int 42
	// str foo
	// NULL
	// int 100
}

func ExampleColVariant_decode() {
	var src proto.ColVariant
	proto.AddVariant(&src, new(proto.ColInt64)).Append(1)
	proto.AddVariant(&src, new(proto.ColStr)).Append("one")

	var buf proto.Buffer
	src.EncodeState(&buf)
	src.EncodeColumn(&buf)

	var v proto.ColVariant
	ints := proto.AddVariant(&v, new(proto.ColInt64))
	strs := proto.AddVariant(&v, new(proto.ColStr))

	r := proto.NewReader(bytes.NewReader(buf.Buf))
	if err := v.DecodeState(r); err != nil {
		panic(err)
	}
	if err := v.DecodeColumn(r, src.Rows()); err != nil {
		panic(err)
	}

	for i := range v.Rows() {
		switch v.Row(i) {
		case ints.D:
			fmt.Println("int", ints.Row(i))
		case strs.D:
			fmt.Println("str", strs.Row(i))
		case proto.VariantNull:
			fmt.Println("NULL")
		}
	}

	// Output:
	// int 1
	// str one
}

func ExampleColVariant_Array() {
	var v proto.ColVariant
	ints := proto.AddVariant(&v, new(proto.ColInt64))
	strs := proto.AddVariant(&v, new(proto.ColStr))

	arr := v.Array()

	ints.Append(1)
	strs.Append("a")
	arr.EndRow() // [1, 'a']

	v.Append(proto.VariantNull)
	arr.EndRow() // [NULL]

	fmt.Println(arr.Type())

	for r := range arr.Rows() {
		var row []any

		for i, d := range arr.RowRange2(r) {
			switch d {
			case ints.D:
				row = append(row, ints.Row(i))
			case strs.D:
				row = append(row, strs.Row(i))
			case proto.VariantNull:
				row = append(row, "NULL")
			}
		}

		fmt.Println(row)
	}

	// Output:
	// Array(Variant(Int64, String))
	// [1 a]
	// [NULL]
}
