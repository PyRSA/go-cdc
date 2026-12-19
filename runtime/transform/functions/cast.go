package functions

import (
	"math"
	"math/big"
	"strconv"
	"strings"
)

func registerCast() {
	Register(Func{Name: "CAST", MinArgs: 2, MaxArgs: 2, ReturnType: TypeUnknown, Eval: evalCast})
	Register(Func{Name: "TRY_CAST", MinArgs: 2, MaxArgs: 2, ReturnType: TypeUnknown, Eval: evalTryCast})
}

func evalCast(ctx Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	target, err := asText("CAST", args[1])
	if err != nil {
		return nil, err
	}
	return Cast(ctx, args[0], target)
}

func evalTryCast(ctx Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	target, err := asText("TRY_CAST", args[1])
	if err != nil {
		return nil, nil
	}
	out, err := Cast(ctx, args[0], target)
	if err != nil {
		return nil, nil
	}
	return out, nil
}

// Cast converts value to the named SQL type. Failure is an error.
func Cast(ctx Context, value any, target string) (any, error) {
	base, precision, scale := splitType(target)
	switch strings.ToUpper(base) {
	case "STRING", "VARCHAR", "CHAR", "TEXT":
		return asText("CAST", value)
	case "BOOLEAN":
		b, err := asBool(value)
		if err != nil {
			text, textErr := asText("CAST", value)
			if textErr != nil {
				return nil, err
			}
			b, err = asBool(text)
			if err != nil {
				return nil, errf("CAST", "cannot convert to BOOLEAN")
			}
		}
		return b, nil
	case "TINYINT", "SMALLINT", "INTEGER", "INT", "BIGINT":
		n, err := asInt64("CAST", value)
		if err != nil {
			return nil, err
		}
		if err := checkIntRange(base, n); err != nil {
			return nil, err
		}
		return n, nil
	case "FLOAT", "DOUBLE":
		r, err := asRat("CAST", value)
		if err != nil {
			return nil, err
		}
		f, _ := r.Float64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errf("CAST", "non-finite number")
		}
		return f, nil
	case "DECIMAL", "NUMERIC":
		r, err := asRat("CAST", value)
		if err != nil {
			return nil, err
		}
		return formatDecimal(r, precision, scale)
	case "DATE":
		ts, err := parseTime(ctx, value)
		if err != nil {
			return nil, err
		}
		return formatTime(ts, TypeDate), nil
	case "TIME":
		ts, err := parseTime(ctx, value)
		if err != nil {
			return nil, err
		}
		return formatTime(ts, TypeTime), nil
	case "TIMESTAMP", "DATETIME":
		ts, err := parseTime(ctx, value)
		if err != nil {
			return nil, err
		}
		return formatTime(ts, TypeTimestamp), nil
	default:
		return nil, errf("CAST", "unsupported type %s", target)
	}
}

func splitType(target string) (string, int, int) {
	text := strings.TrimSpace(target)
	open := strings.IndexByte(text, '(')
	if open < 0 {
		return text, 0, 0
	}
	base := strings.TrimSpace(text[:open])
	inside := strings.TrimSuffix(text[open+1:], ")")
	parts := strings.Split(inside, ",")
	precision, _ := strconv.Atoi(strings.TrimSpace(parts[0]))
	scale := 0
	if len(parts) > 1 {
		scale, _ = strconv.Atoi(strings.TrimSpace(parts[1]))
	}
	return base, precision, scale
}

func checkIntRange(base string, n int64) error {
	switch strings.ToUpper(base) {
	case "TINYINT":
		if n < -128 || n > 127 {
			return errf("CAST", "TINYINT overflow")
		}
	case "SMALLINT":
		if n < -32768 || n > 32767 {
			return errf("CAST", "SMALLINT overflow")
		}
	case "INTEGER", "INT":
		if n < -2147483648 || n > 2147483647 {
			return errf("CAST", "INTEGER overflow")
		}
	}
	return nil
}

func formatDecimal(r *big.Rat, precision, scale int) (any, error) {
	if scale < 0 {
		return nil, errf("CAST", "invalid DECIMAL scale")
	}
	if scale > 0 {
		pow := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil))
		scaled := new(big.Rat).Mul(r, pow)
		if !scaled.IsInt() {
			return nil, errf("CAST", "DECIMAL scale overflow")
		}
	} else if scale == 0 && !r.IsInt() {
		return nil, errf("CAST", "DECIMAL scale overflow")
	}
	text := r.FloatString(scale)
	if precision > 0 {
		digits := strings.ReplaceAll(strings.TrimPrefix(text, "-"), ".", "")
		digits = strings.TrimLeft(digits, "0")
		if digits == "" {
			digits = "0"
		}
		if len(digits) > precision {
			return nil, errf("CAST", "DECIMAL overflow")
		}
	}
	if scale == 0 && !strings.Contains(text, ".") {
		n, err := strconv.ParseInt(text, 10, 64)
		if err == nil {
			return n, nil
		}
	}
	return text, nil
}

// SchemaType maps a CAST target or logical type onto a MySQL-style column type.
func SchemaType(t Type) string {
	switch t {
	case TypeBoolean:
		return "tinyint(1)"
	case TypeInt:
		return "int"
	case TypeBigInt:
		return "bigint"
	case TypeDouble:
		return "double"
	case TypeDecimal:
		return "decimal(38,18)"
	case TypeBinary:
		return "longblob"
	case TypeDate:
		return "date"
	case TypeTime:
		return "time"
	case TypeTimestamp:
		return "datetime(6)"
	case TypeJSON:
		return "json"
	default:
		return "text"
	}
}

func CastReturnType(target string) Type {
	base, _, _ := splitType(target)
	switch strings.ToUpper(base) {
	case "BOOLEAN":
		return TypeBoolean
	case "TINYINT", "SMALLINT", "INTEGER", "INT":
		return TypeInt
	case "BIGINT":
		return TypeBigInt
	case "FLOAT", "DOUBLE":
		return TypeDouble
	case "DECIMAL", "NUMERIC":
		return TypeDecimal
	case "DATE":
		return TypeDate
	case "TIME":
		return TypeTime
	case "TIMESTAMP", "DATETIME":
		return TypeTimestamp
	default:
		return TypeString
	}
}
