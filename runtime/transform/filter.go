package transform

import (
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strings"
)

func lookup(row map[string]any, column string) (any, bool) {
	if row == nil {
		return nil, false
	}
	if value, ok := row[column]; ok {
		return value, true
	}
	for key, value := range row {
		if strings.EqualFold(key, column) {
			return value, true
		}
	}
	return nil, false
}

func equal(left, right any) bool { return compare(left, right, "=") }

func compare(left, right any, op string) bool {
	if isNonFinite(left) || isNonFinite(right) {
		return false
	}
	if li, lok := asRat(left); lok {
		if ri, rok := asRat(right); rok {
			cmp := li.Cmp(ri)
			return cmpResult(cmp, op)
		}
	}
	cmp := strings.Compare(fmt.Sprint(left), fmt.Sprint(right))
	return cmpResult(cmp, op)
}

func cmpResult(cmp int, op string) bool {
	switch op {
	case "=", "==":
		return cmp == 0
	case "!=", "<>":
		return cmp != 0
	case "<":
		return cmp < 0
	case ">":
		return cmp > 0
	case "<=":
		return cmp <= 0
	case ">=":
		return cmp >= 0
	default:
		return false
	}
}

func isNonFinite(value any) bool {
	switch typed := value.(type) {
	case float64:
		return math.IsNaN(typed) || math.IsInf(typed, 0)
	case float32:
		return math.IsNaN(float64(typed)) || math.IsInf(float64(typed), 0)
	default:
		return false
	}
}

func asRat(value any) (*big.Rat, bool) {
	switch typed := value.(type) {
	case int:
		return new(big.Rat).SetInt64(int64(typed)), true
	case int32:
		return new(big.Rat).SetInt64(int64(typed)), true
	case int64:
		return new(big.Rat).SetInt64(typed), true
	case uint32:
		return new(big.Rat).SetUint64(uint64(typed)), true
	case uint64:
		rat := new(big.Rat)
		rat.SetInt(new(big.Int).SetUint64(typed))
		return rat, true
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return nil, false
		}
		rat := new(big.Rat).SetFloat64(typed)
		if rat == nil {
			return nil, false
		}
		return rat, true
	case bool:
		if typed {
			return new(big.Rat).SetInt64(1), true
		}
		return new(big.Rat).SetInt64(0), true
	case string:
		rat := new(big.Rat)
		if _, ok := rat.SetString(typed); ok {
			return rat, true
		}
		return nil, false
	case []byte:
		rat := new(big.Rat)
		if _, ok := rat.SetString(string(typed)); ok {
			return rat, true
		}
		return nil, false
	default:
		return nil, false
	}
}

func like(value, pattern string) bool {
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '\\':
			if i+1 < len(pattern) {
				i++
				b.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
			}
		case '%':
			b.WriteString(".*")
		case '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
		}
	}
	b.WriteString("$")
	re, err := regexp.Compile(b.String())
	if err != nil {
		return false
	}
	return re.MatchString(value)
}
