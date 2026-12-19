// Package functions implements Transform scalar functions.
// The transform package parses expressions and calls this registry;
// this package does not import transform.
package functions

import (
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"
	"unicode/utf8"
)

// Type is a logical result type used for schema inference.
type Type string

const (
	TypeUnknown   Type = ""
	TypeBoolean   Type = "boolean"
	TypeInt       Type = "int"
	TypeBigInt    Type = "bigint"
	TypeDouble    Type = "double"
	TypeDecimal   Type = "decimal"
	TypeString    Type = "string"
	TypeBinary    Type = "binary"
	TypeDate      Type = "date"
	TypeTime      Type = "time"
	TypeTimestamp Type = "timestamp"
	TypeJSON      Type = "json"
)

// Context carries per-pipeline evaluation settings.
type Context struct {
	Location *time.Location
}

func (c Context) loc() *time.Location {
	if c.Location != nil {
		return c.Location
	}
	return time.UTC
}

// Func is one registered scalar function.
type Func struct {
	Name       string
	MinArgs    int
	MaxArgs    int
	ReturnType Type
	Eval       func(ctx Context, args []any) (any, error)
}

func errf(name, format string, args ...any) error {
	return fmt.Errorf("%s: "+format, append([]any{name}, args...)...)
}

func isNull(v any) bool { return v == nil }

func asText(name string, v any) (string, error) {
	switch typed := v.(type) {
	case string:
		if !utf8.ValidString(typed) {
			return "", errf(name, "invalid UTF-8")
		}
		return typed, nil
	case []byte:
		if !utf8.Valid(typed) {
			return "", errf(name, "invalid UTF-8")
		}
		return string(typed), nil
	default:
		return fmt.Sprint(v), nil
	}
}

func asBytes(v any) []byte {
	switch typed := v.(type) {
	case []byte:
		out := make([]byte, len(typed))
		copy(out, typed)
		return out
	case string:
		return []byte(typed)
	default:
		return []byte(fmt.Sprint(v))
	}
}

func asInt64(name string, v any) (int64, error) {
	switch typed := v.(type) {
	case int:
		return int64(typed), nil
	case int32:
		return int64(typed), nil
	case int64:
		return typed, nil
	case uint32:
		return int64(typed), nil
	case uint64:
		if typed > uint64(1<<63-1) {
			return 0, errf(name, "integer overflow")
		}
		return int64(typed), nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return 0, errf(name, "non-finite number")
		}
		if typed != math.Trunc(typed) {
			return 0, errf(name, "expected integer, got %v", typed)
		}
		// float64(MaxInt64) rounds to 2^63, so the upper bound must be exclusive.
		if typed < float64(math.MinInt64) || typed >= 9223372036854775808.0 {
			return 0, errf(name, "integer overflow")
		}
		return int64(typed), nil
	case string:
		r := new(big.Rat)
		if _, ok := r.SetString(typed); !ok || !r.IsInt() {
			return 0, errf(name, "expected integer, got %q", typed)
		}
		if !r.Num().IsInt64() {
			return 0, errf(name, "integer overflow")
		}
		return r.Num().Int64(), nil
	case []byte:
		return asInt64(name, string(typed))
	default:
		return 0, errf(name, "expected integer, got %T", v)
	}
}

func asRat(name string, v any) (*big.Rat, error) {
	switch typed := v.(type) {
	case int:
		return new(big.Rat).SetInt64(int64(typed)), nil
	case int32:
		return new(big.Rat).SetInt64(int64(typed)), nil
	case int64:
		return new(big.Rat).SetInt64(typed), nil
	case uint32:
		return new(big.Rat).SetUint64(uint64(typed)), nil
	case uint64:
		r := new(big.Rat)
		r.SetInt(new(big.Int).SetUint64(typed))
		return r, nil
	case float32:
		return ratFromFloat(name, float64(typed))
	case float64:
		return ratFromFloat(name, typed)
	case string:
		r := new(big.Rat)
		if _, ok := r.SetString(typed); !ok {
			return nil, errf(name, "expected number, got %q", typed)
		}
		return r, nil
	case []byte:
		return asRat(name, string(typed))
	default:
		return nil, errf(name, "expected number, got %T", v)
	}
}

const (
	maxDecimalPrecision = 38
	maxDecimalScale     = 18
	maxDecimalIntDigits = maxDecimalPrecision - maxDecimalScale
)

// CheckDecimal enforces decimal(38,18). Values that need more than 18
// fractional digits or more than 20 integer digits are rejected.
func CheckDecimal(r *big.Rat) error {
	if r.IsInt() {
		return checkDecimalDigits(r.Num().String(), 0)
	}
	scale, ok := terminatingScale(r)
	if !ok {
		return fmt.Errorf("decimal: non-terminating expansion")
	}
	if scale > maxDecimalScale {
		return fmt.Errorf("decimal: scale %d exceeds %d", scale, maxDecimalScale)
	}
	return checkDecimalDigits(r.FloatString(scale), scale)
}

func checkDecimalDigits(text string, scale int) error {
	text = strings.TrimPrefix(text, "-")
	intPart := text
	if i := strings.IndexByte(text, '.'); i >= 0 {
		intPart = text[:i]
	}
	intPart = strings.TrimLeft(intPart, "0")
	if intPart == "" {
		intPart = "0"
	}
	if len(intPart) > maxDecimalIntDigits {
		return fmt.Errorf("decimal: integer precision exceeds %d", maxDecimalIntDigits)
	}
	digits := strings.ReplaceAll(strings.TrimPrefix(text, "-"), ".", "")
	digits = strings.TrimLeft(digits, "0")
	if digits == "" {
		digits = "0"
	}
	if len(digits) > maxDecimalPrecision && scale > 0 {
		return fmt.Errorf("decimal: precision exceeds %d", maxDecimalPrecision)
	}
	return nil
}

// ratString renders a DECIMAL value that fits decimal(38,18).
// Non-terminating expansions and out-of-range precision/scale are rejected.
func ratString(r *big.Rat) (string, error) {
	if err := CheckDecimal(r); err != nil {
		return "", err
	}
	if r.IsInt() {
		return r.Num().String(), nil
	}
	scale, _ := terminatingScale(r)
	text := r.FloatString(scale)
	text = strings.TrimRight(text, "0")
	text = strings.TrimRight(text, ".")
	if text == "-0" {
		return "0", nil
	}
	return text, nil
}

func terminatingScale(r *big.Rat) (int, bool) {
	denom := new(big.Int).Set(r.Denom())
	two := big.NewInt(2)
	five := big.NewInt(5)
	scale2, scale5 := 0, 0
	for new(big.Int).Mod(denom, two).Sign() == 0 {
		denom.Div(denom, two)
		scale2++
	}
	for new(big.Int).Mod(denom, five).Sign() == 0 {
		denom.Div(denom, five)
		scale5++
	}
	if denom.Cmp(big.NewInt(1)) != 0 {
		return 0, false
	}
	if scale2 > scale5 {
		return scale2, true
	}
	return scale5, true
}

// Truthy is the shared IF / CASE / Filter condition conversion.
// Numeric zeros, including 0.0 and "0.00", are false.
func Truthy(v any) bool {
	if v == nil {
		return false
	}
	switch typed := v.(type) {
	case bool:
		return typed
	case int:
		return typed != 0
	case int8:
		return typed != 0
	case int16:
		return typed != 0
	case int32:
		return typed != 0
	case int64:
		return typed != 0
	case uint:
		return typed != 0
	case uint8:
		return typed != 0
	case uint16:
		return typed != 0
	case uint32:
		return typed != 0
	case uint64:
		return typed != 0
	case float32:
		return typed != 0 && !math.IsNaN(float64(typed))
	case float64:
		return typed != 0 && !math.IsNaN(typed)
	case string:
		return truthyText(typed)
	case []byte:
		return truthyText(string(typed))
	default:
		return true
	}
}

func truthyText(text string) bool {
	r := new(big.Rat)
	if _, ok := r.SetString(strings.TrimSpace(text)); ok {
		return r.Sign() != 0
	}
	return true
}

// Coerce converts a runtime value to the inferred logical type.
func Coerce(ctx Context, v any, t Type) (any, error) {
	if v == nil || t == TypeUnknown {
		return v, nil
	}
	switch t {
	case TypeBoolean:
		return Truthy(v), nil
	case TypeInt, TypeBigInt:
		return asInt64("coerce", v)
	case TypeDouble:
		r, err := asRat("coerce", v)
		if err != nil {
			return nil, err
		}
		f, _ := r.Float64()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errf("coerce", "non-finite number")
		}
		return f, nil
	case TypeDecimal:
		r, err := asRat("coerce", v)
		if err != nil {
			return nil, err
		}
		if r.IsInt() && r.Num().IsInt64() {
			if err := CheckDecimal(r); err != nil {
				return nil, err
			}
			return r.Num().Int64(), nil
		}
		return ratString(r)
	case TypeString:
		return asText("coerce", v)
	case TypeDate:
		ts, err := parseTime(ctx, v)
		if err != nil {
			return nil, err
		}
		return formatTime(ts, TypeDate), nil
	case TypeTime:
		ts, err := parseTime(ctx, v)
		if err != nil {
			return nil, err
		}
		return formatTime(ts, TypeTime), nil
	case TypeTimestamp:
		ts, err := parseTime(ctx, v)
		if err != nil {
			return nil, err
		}
		return formatTime(ts, TypeTimestamp), nil
	default:
		return v, nil
	}
}

func asBool(v any) (bool, error) {
	switch typed := v.(type) {
	case bool:
		return typed, nil
	case int64:
		return typed != 0, nil
	case int:
		return typed != 0, nil
	case string:
		switch strings.ToLower(typed) {
		case "true", "1":
			return true, nil
		case "false", "0":
			return false, nil
		}
	}
	return false, fmt.Errorf("expected boolean, got %T", v)
}

func ratFromFloat(name string, v float64) (*big.Rat, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, errf(name, "non-finite number")
	}
	r := new(big.Rat).SetFloat64(v)
	if r == nil {
		return nil, errf(name, "non-finite number")
	}
	return r, nil
}
