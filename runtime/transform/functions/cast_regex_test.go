package functions

import "testing"

func TestCastAndTryCast(t *testing.T) {
	ctx := Context{}
	got, err := Cast(ctx, "12", "INTEGER")
	if err != nil || got != int64(12) {
		t.Fatalf("CAST int=%v err=%v", got, err)
	}
	if _, err := Cast(ctx, "12.3", "INTEGER"); err == nil {
		t.Fatal("CAST should reject non-integer")
	}
	got, err = Call(ctx, "TRY_CAST", []any{"nope", "INTEGER"})
	if err != nil || got != nil {
		t.Fatalf("TRY_CAST=%v err=%v", got, err)
	}
	if _, err := Cast(ctx, "1.239", "DECIMAL(10,2)"); err == nil {
		t.Fatal("CAST DECIMAL should reject extra scale")
	}
	got, err = Cast(ctx, "1.230", "DECIMAL(10,2)")
	if err != nil || got != "1.23" {
		t.Fatalf("CAST DECIMAL=%v err=%v", got, err)
	}
}

func TestRegexFunctions(t *testing.T) {
	ctx := Context{}
	got, err := Call(ctx, "REGEXP_LIKE", []any{"abc123", "[0-9]+"})
	if err != nil || got != true {
		t.Fatalf("REGEXP_LIKE=%v err=%v", got, err)
	}
	got, err = Call(ctx, "REGEXP_REPLACE", []any{"a1b2", "[0-9]", ""})
	if err != nil || got != "ab" {
		t.Fatalf("REGEXP_REPLACE=%v err=%v", got, err)
	}
	got, err = Call(ctx, "REGEXP_EXTRACT", []any{"abc", "a(b)c", int64(1)})
	if err != nil || got != "b" {
		t.Fatalf("REGEXP_EXTRACT=%v err=%v", got, err)
	}
	got, err = Call(ctx, "REGEXP_COUNT", []any{"a1b2", "[0-9]"})
	if err != nil || got != int64(2) {
		t.Fatalf("REGEXP_COUNT=%v err=%v", got, err)
	}
	got, err = Call(ctx, "REGEXP_INSTR", []any{"中国a", "a"})
	if err != nil || got != int64(3) {
		t.Fatalf("REGEXP_INSTR=%v err=%v", got, err)
	}
	got, err = Call(ctx, "REGEXP_SUBSTR", []any{"xxabc", "a.c"})
	if err != nil || got != "abc" {
		t.Fatalf("REGEXP_SUBSTR=%v err=%v", got, err)
	}
	got, err = Call(ctx, "REGEXP_EXTRACT_ALL", []any{"a1b2", "[0-9]", int64(0)})
	if err != nil {
		t.Fatal(err)
	}
	all, ok := got.([]string)
	if !ok || len(all) != 2 || all[0] != "1" || all[1] != "2" {
		t.Fatalf("REGEXP_EXTRACT_ALL=%#v", got)
	}
	if _, err := Call(ctx, "REGEXP_LIKE", []any{"a", "(?=a)"}); err == nil {
		t.Fatal("lookaround should fail")
	}
	if _, err := Call(ctx, "REGEXP_LIKE", []any{"a", `\1`}); err == nil {
		t.Fatal("backreference should fail")
	}
	got, err = Call(ctx, "REGEXP_LIKE", []any{"(?=", "[(?=]+"})
	if err != nil || got != true {
		t.Fatalf("character class lookaround text should be allowed: %v %v", got, err)
	}
	got, err = Call(ctx, "REGEXP_LIKE", []any{`\1`, `\\1`})
	if err != nil || got != true {
		t.Fatalf("escaped backslash should not be treated as backreference: %v %v", got, err)
	}
	if _, err := Call(ctx, "REGEXP_LIKE", []any{"a", "("}); err == nil {
		t.Fatal("invalid regex should fail")
	}
	for i := 0; i < regexCacheLimit+8; i++ {
		_, _ = Call(ctx, "REGEXP_LIKE", []any{"x", "x" + string(rune('a'+i%26)) + string(rune('0'+i/26))})
	}
	if CacheLen() > regexCacheLimit {
		t.Fatalf("cache grew to %d", CacheLen())
	}
}
