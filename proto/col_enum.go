package proto

import (
	"strconv"
	"strings"

	"github.com/go-faster/errors"
)

var (
	_ Column           = (*ColEnum)(nil)
	_ ColumnOf[string] = (*ColEnum)(nil)
	_ Inferable        = (*ColEnum)(nil)
	_ Preparable       = (*ColEnum)(nil)
)

// ColEnum is inference helper for enums.
//
// You can set Values and actual enum mapping will be inferred during query
// execution.
type ColEnum struct {
	t    ColumnType
	base ColumnType

	rawToStr map[int]string
	strToRaw map[string]int
	raw8     ColEnum8
	raw16    ColEnum16

	// Values of ColEnum.
	Values []string
}

func (e *ColEnum) raw() Column {
	if e.t.Base() == ColumnTypeEnum8 {
		return &e.raw8
	}
	return &e.raw16
}

func (e ColEnum) Row(i int) string {
	return e.Values[i]
}

// Append value to Enum8 column.
func (e *ColEnum) Append(v string) {
	e.Values = append(e.Values, v)
}

func (e *ColEnum) AppendArr(vs []string) {
	e.Values = append(e.Values, vs...)
}

func parseEnumLabel(s string) (string, error) {
	if len(s) < 2 || s[1] != '\'' {
		return strings.Trim(s, "'"), nil
	}
	var base, width int
	switch s[0] {
	case 'x', 'X':
		base, width = 16, 2
	case 'b', 'B':
		base, width = 2, 8
	default:
		return strings.Trim(s, "'"), nil
	}
	if len(s) < 3 || s[len(s)-1] != '\'' {
		return "", errors.Errorf("bad enum label %q", s)
	}
	var label strings.Builder
	// Group digits from the right. Only the first byte can be partial.
	digits := s[2 : len(s)-1]
	label.Grow((len(digits) + width - 1) / width)
	n := len(digits) % width
	if n == 0 {
		n = width
	}
	for digits != "" {
		b, err := strconv.ParseUint(digits[:n], base, 8)
		if err != nil {
			return "", errors.Wrap(err, "bad enum label")
		}
		// ClickHouse omits a zero partial binary byte before full bytes.
		if base != 2 || n == width || b != 0 || n == len(digits) {
			label.WriteByte(byte(b))
		}
		digits = digits[n:]
		n = width
	}
	return label.String(), nil
}

func parseEnumNumber(s string, bits int) (int, error) {
	digits := s
	if digits != "" && (digits[0] == '-' || digits[0] == '+') {
		digits = digits[1:]
	}
	// Base zero accepts Go octal literals, but ClickHouse reads 010 as ten.
	base := 10
	if len(digits) > 2 && (digits[:2] == "0x" || digits[:2] == "0X" || digits[:2] == "0b") {
		if digits[2] == '_' {
			return 0, errors.Errorf("bad enum number %q", s)
		}
		base = 0
	} else if strings.Contains(digits, "_") {
		if strings.HasPrefix(digits, "_") || strings.HasSuffix(digits, "_") || strings.Contains(digits, "__") {
			return 0, errors.Errorf("bad enum number %q", s)
		}
		s = strings.ReplaceAll(s, "_", "")
	}
	v, err := strconv.ParseInt(s, base, bits)
	return int(v), err
}

func (e *ColEnum) parse(t ColumnType) error {
	if e.rawToStr == nil {
		e.rawToStr = map[int]string{}
	}
	if e.strToRaw == nil {
		e.strToRaw = map[string]int{}
	}

	bits := 16
	if t.Base() == ColumnTypeEnum8 {
		bits = 8
	}
	elements := t.Elem().String()
	for _, elem := range strings.Split(elements, ",") {
		def := strings.TrimSpace(elem)
		// 'hello' = 1
		left, right, hascomma := strings.Cut(def, "=")
		if !hascomma {
			return errors.Errorf("bad enum definition %q", def)
		}
		left = strings.TrimSpace(left)   // 'hello'
		right = strings.TrimSpace(right) // 1
		idx, err := parseEnumNumber(right, bits)
		if err != nil {
			return errors.Errorf("bad right side of definition %q", right)
		}
		left, err = parseEnumLabel(left)
		if err != nil {
			return err
		}
		e.strToRaw[left] = idx
		e.rawToStr[idx] = left
	}
	return nil
}

func (e *ColEnum) Infer(t ColumnType) error {
	if !strings.HasPrefix(t.Base().String(), "Enum") {
		return errors.Errorf("invalid base %q to infer enum", t.Base())
	}
	if err := e.parse(t); err != nil {
		return errors.Wrap(err, "parse type")
	}
	base := t.Base()
	switch base {
	case ColumnTypeEnum8, ColumnTypeEnum16:
		e.base = base
	default:
		return errors.Errorf("invalid base %q", base)
	}
	e.t = t
	return nil
}

func (e *ColEnum) Rows() int {
	return len(e.Values)
}

func appendEnum[E Enum8 | Enum16](c []E, mapping map[int]string, values []string) ([]string, error) {
	for _, v := range c {
		s, ok := mapping[int(v)]
		if !ok {
			return nil, errors.Errorf("unknown enum value %d", v)
		}
		values = append(values, s)
	}
	return values, nil
}

func (e *ColEnum) DecodeColumn(r *Reader, rows int) error {
	if err := e.raw().DecodeColumn(r, rows); err != nil {
		return errors.Wrap(err, "raw")
	}
	var (
		err error
		v   []string
	)
	switch e.base {
	case ColumnTypeEnum8:
		v, err = appendEnum[Enum8](e.raw8, e.rawToStr, e.Values[:0])
	case ColumnTypeEnum16:
		v, err = appendEnum[Enum16](e.raw16, e.rawToStr, e.Values[:0])
	default:
		return errors.Errorf("invalid enum base %q", e.base)
	}
	if err != nil {
		return errors.Wrap(err, "map values")
	}
	e.Values = v
	return nil
}

func (e *ColEnum) Reset() {
	e.raw().Reset()
	e.Values = e.Values[:0]
}

func (e *ColEnum) Prepare() error {
	e.raw8 = e.raw8[:0]
	e.raw16 = e.raw16[:0]
	for _, v := range e.Values {
		raw, ok := e.strToRaw[v]
		if !ok {
			return errors.Errorf("unknown enum value %q", v)
		}
		switch e.base {
		case ColumnTypeEnum8:
			e.raw8.Append(Enum8(raw))
		case ColumnTypeEnum16:
			e.raw16.Append(Enum16(raw))
		default:
			return errors.Errorf("invalid base %q", e.base)
		}
	}
	return nil
}

func (e *ColEnum) EncodeColumn(b *Buffer) {
	e.raw().EncodeColumn(b)
}

func (e *ColEnum) WriteColumn(w *Writer) {
	e.raw().WriteColumn(w)
}

func (e *ColEnum) Type() ColumnType { return e.t }
