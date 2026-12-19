package functions

import (
	"math"
	"math/big"
	"strings"
	"testing"
)

func TestNumericFunctions(t *testing.T) {
	ctx := Context{}
	must := func(name string, args []any, want any) {
		t.Helper()
		got, err := Call(ctx, name, args)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got != want {
			t.Fatalf("%s=%#v want %#v", name, got, want)
		}
	}
	must("ABS", []any{int64(-3)}, int64(3))
	must("ABS", []any{"-1.50"}, "1.5")
	must("CEIL", []any{"1.2"}, int64(2))
	must("CEILING", []any{"-1.2"}, int64(-1))
	must("FLOOR", []any{"1.8"}, int64(1))
	must("FLOOR", []any{"-1.2"}, int64(-2))
	gotGreatest, errGreatest := GreatestLeast("GREATEST", []any{int64(1), int64(3), int64(2)}, TypeBigInt)
	if errGreatest != nil || gotGreatest != int64(3) {
		t.Fatalf("GREATEST=%v err=%v", gotGreatest, errGreatest)
	}
	gotLeast, errLeast := GreatestLeast("LEAST", []any{int64(1), int64(3), int64(2)}, TypeBigInt)
	if errLeast != nil || gotLeast != int64(1) {
		t.Fatalf("LEAST=%v err=%v", gotLeast, errLeast)
	}
	if got, err := Call(ctx, "ABS", []any{nil}); err != nil || got != nil {
		t.Fatalf("ABS null")
	}
	if got, err := GreatestLeast("GREATEST", []any{int64(1), nil}, TypeBigInt); err != nil || got != nil {
		t.Fatalf("GREATEST null")
	}
	if _, err := Arith("/", int64(1), int64(0)); err == nil {
		t.Fatal("division by zero")
	}
	got, err := Arith("+", int64(2), "3.5")
	if err != nil || got != "5.5" {
		t.Fatalf("arith=%v err=%v", got, err)
	}
	got, err = Call(ctx, "ROUND", []any{"1.5", int64(0)})
	if err != nil || got != int64(2) && got != "2" {
		t.Fatalf("ROUND 1.5=%v err=%v", got, err)
	}
	if _, err := asRat("ABS", math.Inf(1)); err == nil {
		t.Fatal("Inf should be rejected")
	}
}

func TestDecimalPrecisionAndModulo(t *testing.T) {
	tiny, ok := new(big.Rat).SetString("0.00000000000000000001")
	if !ok {
		t.Fatal("parse tiny")
	}
	if _, err := ratString(tiny); err == nil {
		t.Fatal("scale > 18 must fail")
	}
	okRat, _ := new(big.Rat).SetString("0.000000000000000001")
	text, err := ratString(okRat)
	if err != nil || text != "0.000000000000000001" {
		t.Fatalf("ratString 1e-18=%q err=%v", text, err)
	}
	bigInt, _ := new(big.Rat).SetString("123456789012345678901")
	if _, err := ratString(bigInt); err == nil {
		t.Fatal("integer precision > 20 must fail")
	}
	if _, err := Arith("/", int64(1), int64(3)); err == nil {
		t.Fatal("non-terminating division should fail")
	}
	got, err := Arith("%", int64(-7), int64(3))
	if err != nil || got != int64(-1) {
		t.Fatalf("int mod=%v err=%v", got, err)
	}
	for _, tc := range []struct {
		left, right any
		want        int64
	}{
		{int64(-7), int64(3), -1},
		{int64(7), int64(-3), 1},
		{int64(-7), int64(-3), -1},
		{int64(7), int64(3), 1},
		{"-7", "3", -1},
		{uint64(math.MaxInt64), int64(10), int64(math.MaxInt64 % 10)},
		{int64(math.MaxInt64), uint64(1 << 63), math.MaxInt64},
		{uint64(math.MaxUint64), uint64(1 << 63), math.MaxInt64},
		{int64(math.MinInt64), uint64(1<<63 + 1), math.MinInt64},
	} {
		got, err := Arith("%", tc.left, tc.right)
		if err != nil || got != tc.want {
			t.Fatalf("%v %% %v = %v err=%v want %d", tc.left, tc.right, got, err, tc.want)
		}
	}
	if _, err := Arith("%", uint64(1<<63), uint64(math.MaxUint64)); err == nil {
		t.Fatal("remainder > MaxInt64 must overflow")
	}
	got, err = Arith("%", uint64(math.MaxUint64), uint64(1<<63))
	if err != nil || got != int64(math.MaxInt64) {
		t.Fatalf("MaxUint64 mod 2^63 = %v err=%v", got, err)
	}
	got, err = Arith("%", uint64(math.MaxUint64), int64(10))
	if err != nil || got != int64(math.MaxUint64%10) {
		t.Fatalf("MaxUint64 mod 10 = %v err=%v", got, err)
	}
	if _, err := Arith("%", int64(7), int64(0)); err == nil {
		t.Fatal("modulo by zero")
	}
	got, err = Arith("%", float64(-7), float64(3))
	if err != nil || got != float64(-1) {
		t.Fatalf("float mod=%v err=%v", got, err)
	}
	if _, err := Call(Context{}, "GREATEST", []any{int64(1), "a"}); err == nil {
		t.Fatal("GREATEST mixed types should fail")
	}
	if _, err := Call(Context{}, "LEAST", []any{"a", int64(1)}); err == nil {
		t.Fatal("LEAST mixed types should fail")
	}
	if _, err := GreatestLeast("GREATEST", []any{int64(1), "a"}, TypeDecimal); err == nil {
		t.Fatal("GREATEST mixed runtime values should fail numeric compare")
	}
	if _, err := Call(Context{}, "ROUND", []any{"1.23", int64(31)}); err == nil {
		t.Fatal("ROUND scale should fail")
	}
	if _, err := asInt64("CAST", float64(1.5)); err == nil {
		t.Fatal("non-integer float should fail")
	}
	if _, err := asInt64("CAST", float64(9223372036854775808.0)); err == nil {
		t.Fatal("float64 2^63 should overflow int64")
	}
	if _, err := Arith("*", float64(1e308), float64(10)); err == nil {
		t.Fatal("float overflow should fail")
	}
}

func TestGreatestLeastRequiresStaticType(t *testing.T) {
	ctx := Context{}
	if _, err := GreatestLeast("GREATEST", []any{"2", "10"}, TypeUnknown); err == nil {
		t.Fatal("TypeUnknown string GREATEST must fail")
	} else if !strings.Contains(err.Error(), "static type") {
		t.Fatalf("TypeUnknown string GREATEST error=%v", err)
	}
	if _, err := GreatestLeast("LEAST", []any{int64(2), int64(10)}, TypeUnknown); err == nil {
		t.Fatal("TypeUnknown numeric LEAST must fail")
	} else if !strings.Contains(err.Error(), "static type") {
		t.Fatalf("TypeUnknown numeric LEAST error=%v", err)
	}
	if got, err := GreatestLeast("GREATEST", []any{"2", nil}, TypeUnknown); err != nil || got != nil {
		t.Fatalf("TypeUnknown NULL GREATEST=%v err=%v", got, err)
	}
	got, err := GreatestLeast("GREATEST", []any{"2", "10"}, TypeString)
	if err != nil || got != "2" {
		t.Fatalf("TypeString GREATEST=%v err=%v", got, err)
	}
	got, err = GreatestLeast("LEAST", []any{"2", "10"}, TypeString)
	if err != nil || got != "10" {
		t.Fatalf("TypeString LEAST=%v err=%v", got, err)
	}
	got, err = GreatestLeast("GREATEST", []any{"2", "10"}, TypeDecimal)
	if err != nil || got != "10" {
		t.Fatalf("TypeDecimal GREATEST=%v err=%v", got, err)
	}
	got, err = GreatestLeast("GREATEST", []any{"2", "10"}, TypeDouble)
	if err != nil || got != "10" {
		t.Fatalf("TypeDouble GREATEST=%v err=%v", got, err)
	}
	got, err = GreatestLeast("GREATEST", []any{[]byte("2"), []byte("10")}, TypeBinary)
	raw, ok := got.([]byte)
	if err != nil || !ok || string(raw) != "10" {
		t.Fatalf("TypeBinary GREATEST=%#v err=%v", got, err)
	}

	if _, err := Call(ctx, "GREATEST", []any{"2", "10"}); err == nil {
		t.Fatal("untyped Call GREATEST must fail")
	} else if !strings.Contains(err.Error(), "static type") {
		t.Fatalf("untyped Call GREATEST error=%v", err)
	}
	if _, err := Call(ctx, "LEAST", []any{"2", "10"}); err == nil {
		t.Fatal("untyped Call LEAST must fail")
	} else if !strings.Contains(err.Error(), "static type") {
		t.Fatalf("untyped Call LEAST error=%v", err)
	}
	if _, err := Call(ctx, "GREATEST", []any{int64(2), int64(10)}); err == nil {
		t.Fatal("untyped Call GREATEST must not infer numeric type")
	}
	if got, err := Call(ctx, "ABS", []any{int64(-4)}); err != nil || got != int64(4) {
		t.Fatalf("ABS via Call=%v err=%v", got, err)
	}
}
