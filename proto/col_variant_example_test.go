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

	// [1, 'a']
	ints.Append(1)
	strs.Append("a")
	arr.Offsets.Append(uint64(v.Rows()))

	// [NULL]
	v.Append(proto.VariantNull)
	arr.Offsets.Append(uint64(v.Rows()))

	fmt.Println(arr.Type())

	var st int
	for _, end := range arr.Offsets {
		fmt.Print("[")

		for i := st; i < int(end); i++ {
			if i > st {
				fmt.Print(" ")
			}

			switch v.Row(i) {
			case ints.D:
				fmt.Print(ints.Row(i))
			case strs.D:
				fmt.Print(strs.Row(i))
			case proto.VariantNull:
				fmt.Print("NULL")
			}
		}

		fmt.Println("]")

		st = int(end)
	}

	// Output:
	// Array(Variant(Int64, String))
	// [1 a]
	// [NULL]
}
