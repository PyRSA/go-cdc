package functions

import (
	"testing"
	"time"
)

func TestDateExtractAndBounds(t *testing.T) {
	ctx := Context{Location: time.UTC}
	ts := "2024-02-29 13:14:15.000000"
	must := func(name string, args []any, want any) {
		t.Helper()
		got, err := Call(ctx, name, args)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got != want {
			t.Fatalf("%s=%v want %v", name, got, want)
		}
	}
	must("YEAR", []any{ts}, int64(2024))
	must("MONTH", []any{ts}, int64(2))
	must("DAYOFMONTH", []any{ts}, int64(29))
	must("QUARTER", []any{ts}, int64(1))
	must("HOUR", []any{ts}, int64(13))
	must("MINUTE", []any{ts}, int64(14))
	must("SECOND", []any{ts}, int64(15))
	must("DAYOFWEEK", []any{"2024-02-29"}, int64(5)) // Thursday, 1=Sunday
	got, err := Call(ctx, "DATE_FORMAT", []any{ts, "yyyy-MM-dd HH:mm:ss"})
	if err != nil || got != "2024-02-29 13:14:15" {
		t.Fatalf("DATE_FORMAT=%v err=%v", got, err)
	}
	got, err = Call(ctx, "TIMESTAMPADD", []any{"MONTH", int64(1), "2024-01-31"})
	if err != nil || got != "2024-02-29 00:00:00.000000" {
		t.Fatalf("TIMESTAMPADD month end=%v err=%v", got, err)
	}
	got, err = Call(ctx, "TIMESTAMPDIFF", []any{"DAY", "2024-01-02", "2024-01-01"})
	if err != nil || got != int64(-1) {
		t.Fatalf("TIMESTAMPDIFF=%v err=%v", got, err)
	}
	got, err = Call(ctx, "DATE_ADD", []any{"2024-12-31", int64(1)})
	if err != nil || got != "2025-01-01 00:00:00.000000" {
		t.Fatalf("DATE_ADD=%v err=%v", got, err)
	}
	if _, err := Call(ctx, "TO_DATE", []any{"not-a-date"}); err == nil {
		t.Fatal("bad date should fail")
	}
}

func TestCompileZoneOffset(t *testing.T) {
	ctx := Context{Location: time.FixedZone("+08:00", 8*3600)}
	got, err := Call(ctx, "HOUR", []any{"2024-01-01 08:00:00"})
	if err != nil || got != int64(8) {
		t.Fatalf("HOUR=%v err=%v", got, err)
	}
}

func TestDateFormatTZ(t *testing.T) {
	ctx := Context{Location: time.UTC}
	got, err := Call(ctx, "DATE_FORMAT_TZ", []any{"2024-01-01 00:00:00", "yyyy-MM-dd HH:mm:ss", "Asia/Shanghai"})
	if err != nil || got != "2024-01-01 08:00:00" {
		t.Fatalf("DATE_FORMAT_TZ=%v err=%v", got, err)
	}
}

func TestDateAddAndDiffBounds(t *testing.T) {
	ctx := Context{Location: time.UTC}
	got, err := Call(ctx, "DATE_ADD", []any{"2024-01-01 13:14:15", int64(1)})
	if err != nil || got != "2024-01-02 13:14:15.000000" {
		t.Fatalf("DATE_ADD datetime=%v err=%v", got, err)
	}
	got, err = Call(ctx, "DATE_ADD", []any{"2024-01-01", int64(1)})
	if err != nil || got != "2024-01-02 00:00:00.000000" {
		t.Fatalf("DATE_ADD date-only=%v err=%v", got, err)
	}
	got, err = Call(ctx, "TIMESTAMPDIFF", []any{"MONTH", "2024-01-31", "2024-02-29"})
	if err != nil || got != int64(0) {
		t.Fatalf("TIMESTAMPDIFF month end=%v err=%v", got, err)
	}
	got, err = Call(ctx, "TIMESTAMPDIFF", []any{"MONTH", "2023-12-31", "2024-01-31"})
	if err != nil || got != int64(1) {
		t.Fatalf("TIMESTAMPDIFF cross year=%v err=%v", got, err)
	}
	got, err = Call(ctx, "TIMESTAMPDIFF", []any{"QUARTER", "2024-01-15", "2024-04-14"})
	if err != nil || got != int64(0) {
		t.Fatalf("TIMESTAMPDIFF quarter=%v err=%v", got, err)
	}
	got, err = Call(ctx, "TIMESTAMPDIFF", []any{"YEAR", "2023-06-01", "2024-05-31"})
	if err != nil || got != int64(0) {
		t.Fatalf("TIMESTAMPDIFF year=%v err=%v", got, err)
	}
}

func TestTimestampLTZAndDateFormatTokens(t *testing.T) {
	ctx := Context{Location: time.FixedZone("+08:00", 8*3600)}
	plain, err := Call(ctx, "TO_TIMESTAMP", []any{"2024-01-01T00:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	ltz, err := Call(ctx, "TO_TIMESTAMP_LTZ", []any{"2024-01-01T00:00:00Z"})
	if err != nil {
		t.Fatal(err)
	}
	if plain != "2024-01-01 00:00:00.000000" {
		t.Fatalf("TO_TIMESTAMP=%v", plain)
	}
	if ltz != "2024-01-01 08:00:00.000000" {
		t.Fatalf("TO_TIMESTAMP_LTZ=%v", ltz)
	}
	got, err := Call(ctx, "DATE_FORMAT", []any{"2024-01-02 03:04:05", "yyyy-MM-dd'T'HH:mm:ss"})
	if err != nil || got != "2024-01-02T03:04:05" {
		t.Fatalf("quoted literal=%v err=%v", got, err)
	}
	if _, err := Call(ctx, "DATE_FORMAT", []any{"2024-01-02", "yyyy-MM-dd E"}); err == nil {
		t.Fatal("unsupported DATE_FORMAT token should fail")
	}
}
