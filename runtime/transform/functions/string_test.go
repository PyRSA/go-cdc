package functions

import (
	"testing"
)

func TestLengthUnicode(t *testing.T) {
	ctx := Context{}
	cases := []struct {
		in    string
		bytes int64
		chars int64
	}{
		{"hello", 5, 5},
		{"中国", 6, 2},
		{"ABC中国", 9, 5},
		{"😀", 4, 1},
		{"e\u0301", 3, 2},
		{"", 0, 0},
	}
	for _, tc := range cases {
		got, err := Call(ctx, "LENGTH", []any{tc.in})
		if err != nil || got != tc.bytes {
			t.Fatalf("LENGTH(%q)=%v err=%v want %d", tc.in, got, err, tc.bytes)
		}
		got, err = Call(ctx, "BYTE_LENGTH", []any{tc.in})
		if err != nil || got != tc.bytes {
			t.Fatalf("BYTE_LENGTH(%q)=%v", tc.in, got)
		}
		got, err = Call(ctx, "CHAR_LENGTH", []any{tc.in})
		if err != nil || got != tc.chars {
			t.Fatalf("CHAR_LENGTH(%q)=%v err=%v want %d", tc.in, got, err, tc.chars)
		}
		got, err = Call(ctx, "LEN", []any{tc.in})
		if err != nil || got != tc.chars {
			t.Fatalf("LEN(%q)=%v", tc.in, got)
		}
	}
}

func TestStringFunctions(t *testing.T) {
	ctx := Context{}
	must := func(name string, args []any, want any) {
		t.Helper()
		got, err := Call(ctx, name, args)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got != want {
			t.Fatalf("%s%v=%#v want %#v", name, args, got, want)
		}
	}
	must("UPPER", []any{"Ab"}, "AB")
	must("LOWER", []any{"Ab"}, "ab")
	must("TRIM", []any{"  a  "}, "a")
	must("LTRIM", []any{"xxa", "x"}, "a")
	must("RTRIM", []any{"axx", "x"}, "a")
	must("BTRIM", []any{"xxaxx", "x"}, "a")
	must("CONCAT", []any{"a", "b"}, "ab")
	must("REPLACE", []any{"aba", "a", "c"}, "cbc")
	must("REPEAT", []any{"ab", int64(2)}, "abab")
	must("STARTSWITH", []any{"abc", "ab"}, true)
	must("ENDSWITH", []any{"abc", "bc"}, true)
	must("SUBSTRING", []any{"中国人", int64(2), int64(1)}, "国")
	must("LEFT", []any{"中国", int64(1)}, "中")
	must("RIGHT", []any{"中国", int64(1)}, "国")
	must("POSITION", []any{"国", "中国"}, int64(2))
	must("LOCATE", []any{"a", "banana", int64(3)}, int64(4))
	must("INSTR", []any{"中国", "国"}, int64(2))
	must("LPAD", []any{"a", int64(3), "x"}, "xxa")
	must("RPAD", []any{"a", int64(3), "x"}, "axx")
	must("CONCAT_WS", []any{"-", "a", nil, "b"}, "a-b")
	must("OVERLAY", []any{"abcd", "X", int64(2), int64(2)}, "aXd")
	must("SUBSTRING", []any{"abcd", int64(1), int64(1 << 62)}, "abcd")
	must("SUBSTRING", []any{"abcd", int64(1 << 62), int64(1)}, "")
	must("OVERLAY", []any{"abcd", "X", int64(1 << 62), int64(1 << 62)}, "abcdX")
	must("TO_BASE64", []any{"hi"}, "aGk=")
	must("FROM_BASE64", []any{"aGk="}, "hi")

	if got, err := Call(ctx, "CONCAT", []any{"a", nil}); err != nil || got != nil {
		t.Fatalf("CONCAT null: %v %v", got, err)
	}
	if _, err := Call(ctx, "REPEAT", []any{"a", int64(maxRepeat + 1)}); err == nil {
		t.Fatal("REPEAT should reject huge counts")
	}
	if _, err := Call(ctx, "LPAD", []any{"a", int64(maxRepeat + 1), "x"}); err == nil {
		t.Fatal("LPAD should reject huge lengths")
	}
	if _, err := Call(ctx, "RPAD", []any{"a", int64(maxRepeat + 1), "x"}); err == nil {
		t.Fatal("RPAD should reject huge lengths")
	}
	if _, err := Call(ctx, "LPAD", []any{"a", float64(3.5), "x"}); err == nil {
		t.Fatal("LPAD should reject non-integer length")
	}
	if _, err := Call(ctx, "CHAR_LENGTH", []any{string([]byte{0xff})}); err == nil {
		t.Fatal("invalid UTF-8 should fail")
	}
	if got, err := Call(ctx, "LENGTH", []any{nil}); err != nil || got != nil {
		t.Fatalf("LENGTH null: %v %v", got, err)
	}
}

func TestFromBase64Binary(t *testing.T) {
	got, err := Call(Context{}, "FROM_BASE64_BINARY", []any{"/w=="})
	if err != nil {
		t.Fatal(err)
	}
	raw, ok := got.([]byte)
	if !ok || len(raw) != 1 || raw[0] != 0xff {
		t.Fatalf("got %#v", got)
	}
}
