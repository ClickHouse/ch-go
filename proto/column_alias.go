package proto

import (
	"strconv"
	"strings"
)

// canonicalColumnType resolves the type families that ClickHouse registers
// as case-insensitive. Keep arguments such as time zone names verbatim.
func canonicalColumnType(t ColumnType) ColumnType {
	base := t.Base()
	switch base {
	case ColumnTypeArray, ColumnTypeNullable, ColumnTypeLowCardinality:
		elem := t.Elem()
		if inner := canonicalColumnType(elem); inner != elem {
			return base.Sub(inner)
		}
		return t
	}

	name := canonicalTypeName(base)
	if t == base {
		return name
	}
	if end := strings.LastIndexByte(t.String(), ')'); end != len(t)-1 {
		// ClickHouse parses `INT(11) UNSIGNED` as the alias `INT UNSIGNED`.
		suffix := strings.TrimSpace(t.String()[end+1:])
		if !strings.EqualFold(suffix, "SIGNED") && !strings.EqualFold(suffix, "UNSIGNED") {
			return t
		}
		name = canonicalTypeName(base + " " + ColumnType(suffix))
	}
	switch name {
	case ColumnTypeString, ColumnTypeInt8, ColumnTypeInt16, ColumnTypeInt32, ColumnTypeInt64,
		ColumnTypeUInt8, ColumnTypeUInt16, ColumnTypeUInt32, ColumnTypeUInt64:
		// The display width does not affect the stored type.
		if isDisplayWidth(t.Elem().String()) {
			return name
		}
	case ColumnTypeFloat32, ColumnTypeFloat64, ColumnTypeBFloat16:
		// Floating-point types also accept an optional number of decimal places.
		width, places, hasPlaces := strings.Cut(t.Elem().String(), ",")
		if isDisplayWidth(width) && (!hasPlaces || isDisplayWidth(places)) {
			return name
		}
	case ColumnTypeFixedString, ColumnTypeDateTime, ColumnTypeDateTime64,
		ColumnTypeDecimal, ColumnTypeDecimal32, ColumnTypeDecimal64, ColumnTypeDecimal128, ColumnTypeDecimal256:
		if name != base {
			return name + t[len(base):]
		}
	}
	return t
}

func isDisplayWidth(s string) bool {
	_, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
	return err == nil
}

// These names follow system.data_type_families. Native names such as
// Int64 and String are case-sensitive even when their SQL aliases are not.
func canonicalTypeName(name ColumnType) ColumnType {
	switch strings.ToUpper(name.String()) {
	case "TINYINT", "INT1", "BYTE", "TINYINT SIGNED", "INT1 SIGNED":
		return ColumnTypeInt8
	case "SMALLINT", "SMALLINT SIGNED":
		return ColumnTypeInt16
	case "INT", "INTEGER", "MEDIUMINT", "MEDIUMINT SIGNED", "INT SIGNED", "INTEGER SIGNED":
		return ColumnTypeInt32
	case "BIGINT", "BIGINT SIGNED", "SIGNED":
		return ColumnTypeInt64
	case "TINYINT UNSIGNED", "INT1 UNSIGNED":
		return ColumnTypeUInt8
	case "SMALLINT UNSIGNED", "YEAR":
		return ColumnTypeUInt16
	case "MEDIUMINT UNSIGNED", "INT UNSIGNED", "INTEGER UNSIGNED":
		return ColumnTypeUInt32
	case "UNSIGNED", "BIGINT UNSIGNED", "BIT", "SET":
		return ColumnTypeUInt64
	case "FLOAT", "REAL", "SINGLE":
		return ColumnTypeFloat32
	case "DOUBLE", "DOUBLE PRECISION":
		return ColumnTypeFloat64
	case "BOOL", "BOOLEAN":
		return ColumnTypeBool
	case "CHAR", "NCHAR", "CHARACTER", "VARCHAR", "NVARCHAR", "VARCHAR2",
		"TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "BLOB", "CLOB", "TINYBLOB",
		"MEDIUMBLOB", "LONGBLOB", "BYTEA", "CHARACTER LARGE OBJECT", "CHARACTER VARYING",
		"CHAR LARGE OBJECT", "CHAR VARYING", "NATIONAL CHAR", "NATIONAL CHARACTER",
		"NATIONAL CHARACTER LARGE OBJECT", "NATIONAL CHARACTER VARYING", "NATIONAL CHAR VARYING",
		"NCHAR VARYING", "NCHAR LARGE OBJECT", "BINARY LARGE OBJECT", "BINARY VARYING", "VARBINARY":
		return ColumnTypeString
	case "BINARY":
		return ColumnTypeFixedString
	case "INET4":
		return ColumnTypeIPv4
	case "INET6":
		return ColumnTypeIPv6
	case "DATE":
		return ColumnTypeDate
	case "DATE32":
		return ColumnTypeDate32
	case "DATETIME", "DATETIME32", "TIMESTAMP":
		return ColumnTypeDateTime
	case "DATETIME64":
		return ColumnTypeDateTime64
	case "TIME":
		return ColumnTypeTime32
	case "TIME64":
		return ColumnTypeTime64
	case "DECIMAL", "DEC", "NUMERIC", "FIXED":
		return ColumnTypeDecimal
	case "DECIMAL32":
		return ColumnTypeDecimal32
	case "DECIMAL64":
		return ColumnTypeDecimal64
	case "DECIMAL128":
		return ColumnTypeDecimal128
	case "DECIMAL256":
		return ColumnTypeDecimal256
	default:
		return name
	}
}
