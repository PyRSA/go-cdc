package functions

import (
	"math"
	"math/big"
	"strings"
)

func registerNumeric() {
	Register(Func{Name: "ABS", MinArgs: 1, MaxArgs: 1, ReturnType: TypeDecimal, Eval: evalAbs})
	Register(Func{Name: "CEIL", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalCeil})
	Register(Func{Name: "CEILING", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalCeil})
	Register(Func{Name: "FLOOR", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalFloor})
	Register(Func{Name: "ROUND", MinArgs: 1, MaxArgs: 2, ReturnType: TypeDecimal, Eval: evalRound})
	Register(Func{Name: "GREATEST", MinArgs: 1, MaxArgs: -1, ReturnType: TypeDecimal, Eval: evalGreatest})
	Register(Func{Name: "LEAST", MinArgs: 1, MaxArgs: -1, ReturnType: TypeDecimal, Eval: evalLeast})
}

func numericResult(r *big.Rat) (any, error) {
	if err := CheckDecimal(r); err != nil {
		return nil, err
	}
	if r.IsInt() && r.Num().IsInt64() {
		return r.Num().Int64(), nil
	}
	return ratString(r)
}

func evalAbs(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	r, err := asRat("ABS", args[0])
	if err != nil {
		return nil, err
	}
	return numericResult(r.Abs(r))
}

func evalCeil(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	r, err := asRat("CEIL", args[0])
	if err != nil {
		return nil, err
	}
	n, err := ceilRat(r)
	if err != nil {
		return nil, err
	}
	return n, nil
}

func evalFloor(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	r, err := asRat("FLOOR", args[0])
	if err != nil {
		return nil, err
	}
	n, err := floorRat(r)
	if err != nil {
		return nil, err
	}
	return n, nil
}

func evalRound(_ Context, args []any) (any, error) {
	if isNull(args[0]) || (len(args) == 2 && isNull(args[1])) {
		return nil, nil
	}
	r, err := asRat("ROUND", args[0])
	if err != nil {
		return nil, err
	}
	scale := int64(0)
	if len(args) == 2 {
		scale, err = asInt64("ROUND", args[1])
		if err != nil {
			return nil, err
		}
	}
	if scale < -30 || scale > 30 {
		return nil, errf("ROUND", "scale %d out of range", scale)
	}
	// Half away from zero, matching MySQL ROUND.
	pow := new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(abs64(scale)), nil))
	scaled := new(big.Rat).Set(r)
	if scale >= 0 {
		scaled.Mul(scaled, pow)
	} else {
		scaled.Quo(scaled, pow)
	}
	rounded, err := roundHalfAway(scaled)
	if err != nil {
		return nil, err
	}
	out := new(big.Rat).SetInt(rounded)
	if scale >= 0 {
		out.Quo(out, pow)
	} else {
		out.Mul(out, pow)
	}
	return numericResult(out)
}

func ceilRat(r *big.Rat) (int64, error) {
	n := floorOrCeil(r, true)
	if !n.IsInt64() {
		return 0, errf("CEIL", "integer overflow")
	}
	return n.Int64(), nil
}

func floorRat(r *big.Rat) (int64, error) {
	n := floorOrCeil(r, false)
	if !n.IsInt64() {
		return 0, errf("FLOOR", "integer overflow")
	}
	return n.Int64(), nil
}

func floorOrCeil(r *big.Rat, ceil bool) *big.Int {
	quo, rem := new(big.Int).QuoRem(r.Num(), r.Denom(), new(big.Int))
	if rem.Sign() == 0 {
		return quo
	}
	if ceil && r.Sign() > 0 {
		return quo.Add(quo, big.NewInt(1))
	}
	if !ceil && r.Sign() < 0 {
		return quo.Sub(quo, big.NewInt(1))
	}
	return quo
}

func roundHalfAway(r *big.Rat) (*big.Int, error) {
	quo, rem := new(big.Int).QuoRem(r.Num(), r.Denom(), new(big.Int))
	twice := new(big.Int).Abs(rem)
	twice.Mul(twice, big.NewInt(2))
	if twice.Cmp(r.Denom()) >= 0 {
		if r.Sign() >= 0 {
			quo.Add(quo, big.NewInt(1))
		} else {
			quo.Sub(quo, big.NewInt(1))
		}
	}
	return quo, nil
}

func abs64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func evalGreatest(_ Context, _ []any) (any, error) {
	return nil, errf("GREATEST", "requires a resolved static type; comparison cannot be inferred from runtime arguments")
}

func evalLeast(_ Context, _ []any) (any, error) {
	return nil, errf("LEAST", "requires a resolved static type; comparison cannot be inferred from runtime arguments")
}

// GreatestLeast compares arguments using the statically unified type.
// TypeString uses lexicographic order even when the text looks numeric.
// Numeric types keep exact rational comparison. TypeUnknown fails closed
// unless a NULL argument already decides the result. Other known types keep
// the previous runtime comparison so TypeBinary is not treated as TypeString.
func GreatestLeast(name string, args []any, typ Type) (any, error) {
	greatest := strings.EqualFold(name, "GREATEST")
	switch typ {
	case TypeString:
		return minMaxString(name, args, greatest)
	case TypeInt, TypeBigInt, TypeDouble, TypeDecimal:
		return minMaxNumeric(name, args, greatest)
	case TypeUnknown:
		for _, arg := range args {
			if isNull(arg) {
				return nil, nil
			}
		}
		return nil, errf(name, "cannot compare arguments without a resolved static type")
	default:
		return minMax(name, args, greatest)
	}
}

func minMax(name string, args []any, greatest bool) (any, error) {
	var best any
	var bestRat *big.Rat
	var numeric *bool
	for _, arg := range args {
		if isNull(arg) {
			return nil, nil
		}
		r, err := asRat(name, arg)
		isNum := err == nil
		if numeric == nil {
			numeric = &isNum
		} else if *numeric != isNum {
			return nil, errf(name, "mixed types cannot be compared")
		}
		if !isNum {
			if best == nil {
				best = arg
				continue
			}
			left, leftErr := asText(name, arg)
			if leftErr != nil {
				return nil, leftErr
			}
			right, rightErr := asText(name, best)
			if rightErr != nil {
				return nil, rightErr
			}
			if greatest && left > right || !greatest && left < right {
				best = arg
			}
			continue
		}
		if bestRat == nil {
			bestRat = r
			best = arg
			continue
		}
		cmp := r.Cmp(bestRat)
		if greatest && cmp > 0 || !greatest && cmp < 0 {
			bestRat = r
			best = arg
		}
	}
	return best, nil
}

func minMaxString(name string, args []any, greatest bool) (any, error) {
	var best any
	var bestText string
	for _, arg := range args {
		if isNull(arg) {
			return nil, nil
		}
		text, err := asText(name, arg)
		if err != nil {
			return nil, err
		}
		if best == nil || greatest && text > bestText || !greatest && text < bestText {
			best = arg
			bestText = text
		}
	}
	return best, nil
}

func minMaxNumeric(name string, args []any, greatest bool) (any, error) {
	var best any
	var bestRat *big.Rat
	for _, arg := range args {
		if isNull(arg) {
			return nil, nil
		}
		r, err := asRat(name, arg)
		if err != nil {
			return nil, err
		}
		if best == nil {
			best = arg
			bestRat = r
			continue
		}
		cmp := r.Cmp(bestRat)
		if greatest && cmp > 0 || !greatest && cmp < 0 {
			best = arg
			bestRat = r
		}
	}
	return best, nil
}

// Arith applies +, -, *, /, % without converting every value to float64.
func Arith(op string, left, right any) (any, error) {
	if isNull(left) || isNull(right) {
		return nil, nil
	}
	_, leftFloat := left.(float64)
	_, rightFloat := right.(float64)
	if leftFloat || rightFloat {
		lf, err := asFloat(left)
		if err != nil {
			return nil, err
		}
		rf, err := asFloat(right)
		if err != nil {
			return nil, err
		}
		var out float64
		switch op {
		case "+":
			out = lf + rf
		case "-":
			out = lf - rf
		case "*":
			out = lf * rf
		case "/":
			if rf == 0 {
				return nil, errf("arith", "division by zero")
			}
			out = lf / rf
		case "%":
			if rf == 0 {
				return nil, errf("arith", "division by zero")
			}
			out = math.Mod(lf, rf)
		default:
			return nil, errf("arith", "unknown operator %s", op)
		}
		if math.IsNaN(out) || math.IsInf(out, 0) {
			return nil, errf("arith", "non-finite result")
		}
		return out, nil
	}
	lr, err := asRat("arith", left)
	if err != nil {
		return nil, err
	}
	rr, err := asRat("arith", right)
	if err != nil {
		return nil, err
	}
	out := new(big.Rat)
	switch op {
	case "+":
		out.Add(lr, rr)
	case "-":
		out.Sub(lr, rr)
	case "*":
		out.Mul(lr, rr)
	case "/":
		if rr.Sign() == 0 {
			return nil, errf("arith", "division by zero")
		}
		out.Quo(lr, rr)
	case "%":
		if rr.Sign() == 0 {
			return nil, errf("arith", "division by zero")
		}
		if !lr.IsInt() || !rr.IsInt() {
			return nil, errf("arith", "modulo requires integers")
		}
		return truncatedMod(lr.Num(), rr.Num())
	default:
		return nil, errf("arith", "unknown operator %s", op)
	}
	return numericResult(out)
}

// truncatedMod matches math.Mod / MySQL MOD: the remainder has the sign of the dividend.
func truncatedMod(left, right *big.Int) (int64, error) {
	rem := new(big.Int).Rem(left, right)
	if !rem.IsInt64() {
		return 0, errf("arith", "modulo overflow")
	}
	return rem.Int64(), nil
}

func asFloat(v any) (float64, error) {
	r, err := asRat("arith", v)
	if err != nil {
		return 0, err
	}
	f, _ := r.Float64()
	return f, nil
}
