package transform

import (
	"crypto/md5"
	"encoding/hex"
	"math"
	"testing"

	"github.com/PyRSA/go-cdc/common/event"
	"github.com/PyRSA/go-cdc/common/schema"
	"github.com/PyRSA/go-cdc/composer/definition"
	"github.com/PyRSA/go-cdc/runtime/transform/functions"
)

func md5hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestComputedProjectionAndFilter(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `demo_db\.orders`,
		Projection:  "id, name, MD5(name) AS name_md5, LENGTH(name) AS name_bytes, CHAR_LENGTH(name) AS name_chars, LEN(name) AS name_len, YEAR(create_time) AS create_year, MONTH(create_time) AS create_month, REGEXP_REPLACE(phone, '[^0-9]', '') AS phone_digits, CHAR_LENGTH(name) + 1 AS n",
		Filter:      "CHAR_LENGTH(name) > 1 AND YEAR(create_time) >= 2025 AND REGEXP_LIKE(phone, '^[0-9+()-]+$')",
	}})
	if err != nil {
		t.Fatal(err)
	}
	row := map[string]any{
		"id": int64(1), "name": "中国", "create_time": "2025-03-04 05:06:07.000000", "phone": "12-34",
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "demo_db", SourceTable: "orders", After: row,
	})
	if err != nil || !ok {
		t.Fatalf("apply ok=%v err=%v", ok, err)
	}
	if got.After["name_md5"] != md5hex("中国") {
		t.Fatalf("md5=%v", got.After["name_md5"])
	}
	if got.After["name_bytes"] != int64(6) || got.After["name_chars"] != int64(2) || got.After["name_len"] != int64(2) {
		t.Fatalf("lengths %#v", got.After)
	}
	if got.After["create_year"] != int64(2025) || got.After["phone_digits"] != "1234" {
		t.Fatalf("computed %#v", got.After)
	}
	if got.Columns[2] != "name_md5" {
		t.Fatalf("order %#v", got.Columns)
	}

	_, ok, err = set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "demo_db", SourceTable: "orders",
		After: map[string]any{"id": int64(2), "name": "A", "create_time": "2025-03-04 05:06:07", "phone": "1"},
	})
	if err != nil || ok {
		t.Fatalf("short name should drop ok=%v err=%v", ok, err)
	}
}

func TestProjectionSyntax(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "id, CONCAT(name, ',', city) AS label, UPPER(TRIM(name)) AS uname",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpRead, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"id": int64(1), "name": " a ", "city": "hz"},
	})
	if err != nil || !ok {
		t.Fatal(err, ok)
	}
	if got.After["label"] != " a ,hz" || got.After["uname"] != "A" {
		t.Fatalf("%#v", got.After)
	}
	if _, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Projection: "MD5(name) AS x, SHA1(name) AS x"}}); err == nil {
		t.Fatal("duplicate alias should fail")
	}
}

func TestConditionalShortCircuit(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "id, IF(1 = 1, 1, 1 / 0) AS v, CASE WHEN id = 1 THEN 1 ELSE CAST('x' AS INTEGER) END AS c, COALESCE(missing, name) AS n",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"id": int64(1), "name": "bob", "missing": nil},
	})
	if err != nil || !ok {
		t.Fatalf("short circuit failed: %v ok=%v", err, ok)
	}
	if got.After["v"] != int64(1) || got.After["c"] != int64(1) || got.After["n"] != "bob" {
		t.Fatalf("%#v", got.After)
	}
}

func TestCDCComputedBeforeAfter(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "id, name, MD5(name) AS name_md5",
		Filter:      "CHAR_LENGTH(name) > 3",
	}})
	if err != nil {
		t.Fatal(err)
	}
	alice, bob, ann := "Alice", "Bobby", "Ann"

	got, ok, err := set.Apply(event.Event{
		Op: event.OpUpdate, SourceDatabase: "db", SourceTable: "t",
		Before: map[string]any{"id": int64(1), "name": alice},
		After:  map[string]any{"id": int64(1), "name": bob},
	})
	if err != nil || !ok || got.Op != event.OpUpdate {
		t.Fatalf("stay-in %#v ok=%v err=%v", got, ok, err)
	}
	if got.Before["name_md5"] != md5hex(alice) || got.After["name_md5"] != md5hex(bob) {
		t.Fatalf("before/after md5 %#v %#v", got.Before, got.After)
	}

	got, ok, err = set.Apply(event.Event{
		Op: event.OpUpdate, SourceDatabase: "db", SourceTable: "t",
		Before: map[string]any{"id": int64(1), "name": alice},
		After:  map[string]any{"id": int64(1), "name": ann},
	})
	if err != nil || !ok || got.Op != event.OpDelete {
		t.Fatalf("fall-out %#v ok=%v err=%v", got, ok, err)
	}
	if got.Before["name_md5"] != md5hex(alice) {
		t.Fatalf("delete before %#v", got.Before)
	}

	got, ok, err = set.Apply(event.Event{
		Op: event.OpUpdate, SourceDatabase: "db", SourceTable: "t",
		Before: map[string]any{"id": int64(1), "name": ann},
		After:  map[string]any{"id": int64(1), "name": alice},
	})
	if err != nil || !ok || got.Op != event.OpCreate || got.After["name_md5"] != md5hex(alice) {
		t.Fatalf("fall-in %#v ok=%v err=%v", got, ok, err)
	}

	_, ok, err = set.Apply(event.Event{
		Op: event.OpUpdate, SourceDatabase: "db", SourceTable: "t",
		Before: map[string]any{"id": int64(1), "name": ann},
		After:  map[string]any{"id": int64(1), "name": "Bo"},
	})
	if err != nil || ok {
		t.Fatalf("stay-out should drop ok=%v err=%v", ok, err)
	}

	got, ok, err = set.Apply(event.Event{
		Op: event.OpDelete, SourceDatabase: "db", SourceTable: "t",
		Before: map[string]any{"id": int64(1), "name": alice},
	})
	if err != nil || !ok || got.Before["name_md5"] != md5hex(alice) {
		t.Fatalf("delete %#v ok=%v err=%v", got, ok, err)
	}
}

func TestComputedSchema(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "id, MD5(name) AS name_md5, CHAR_LENGTH(name) AS name_chars, UNHEX(hexcol) AS raw",
	}})
	if err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "id", Type: "int"},
			{Name: "name", Type: "varchar(8)"},
			{Name: "hexcol", Type: "varchar(8)"},
		},
		PrimaryKeys: []string{"id"},
	})
	if len(out.Columns) != 4 {
		t.Fatalf("%#v", out.Columns)
	}
	if out.Columns[1].Name != "name_md5" || out.Columns[1].Type != "text" {
		t.Fatalf("md5 schema %#v", out.Columns[1])
	}
	if out.Columns[2].Type != "bigint" {
		t.Fatalf("len schema %#v", out.Columns[2])
	}
	if out.Columns[3].Type != "longblob" {
		t.Fatalf("unhex schema %#v", out.Columns[3])
	}
}

func TestCompileZoneAcceptsOffset(t *testing.T) {
	if _, err := CompileZone(nil, "+08:00"); err != nil {
		t.Fatal(err)
	}
}

func TestValidateFilterWithoutProjection(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Filter:      "CHAR_LENGTH(missing) > 1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := set.Validate("db", "t", []string{"id", "name"}); err == nil {
		t.Fatal("omitted projection must still validate filter columns")
	}
	set, err = Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "*",
		Filter:      "YEAR(missing) >= 2025",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := set.Validate("db", "t", []string{"id", "name"}); err == nil {
		t.Fatal("* projection must still validate filter columns")
	}
}

func TestFilterArithmeticAndNull(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Filter:      "amt + 1 > 10 AND name IS NOT NULL",
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"amt": int64(10), "name": "a"},
	})
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

func TestDecimalLiteralSchema(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "id, 1.5 + 2.25 AS amt, 1 + 2 AS n",
	}})
	if err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{{Name: "id", Type: "int"}},
	})
	if out.Columns[1].Type != "decimal(38,18)" {
		t.Fatalf("decimal schema %#v", out.Columns[1])
	}
	if out.Columns[2].Type != "bigint" {
		t.Fatalf("int schema %#v", out.Columns[2])
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"id": int64(1)},
	})
	if err != nil || !ok || got.After["amt"] != "3.75" {
		t.Fatalf("amt=%v ok=%v err=%v", got.After["amt"], ok, err)
	}
}

func TestConditionalTypeCheck(t *testing.T) {
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "IF(1 = 1, 1, 'x') AS v",
	}}); err == nil {
		t.Fatal("IF mixed types should fail")
	}
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "COALESCE(1, 'x') AS v",
	}}); err == nil {
		t.Fatal("COALESCE mixed types should fail")
	}
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "CASE WHEN 1 = 1 THEN 1 ELSE 'x' END AS v",
	}}); err == nil {
		t.Fatal("CASE mixed types should fail")
	}
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "IF(flag, n, s) AS v",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := set.ValidateSchema(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "flag", Type: "tinyint(1)"},
			{Name: "n", Type: "int"},
			{Name: "s", Type: "varchar(8)"},
		},
	}); err == nil {
		t.Fatal("schema IF mixed types should fail")
	}
}

func TestDateAddKeepsDateTime(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "DATE_ADD(created, 1) AS next_day",
	}})
	if err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{{Name: "created", Type: "datetime"}},
	})
	if out.Columns[0].Type != "datetime(6)" {
		t.Fatalf("DATE_ADD schema %#v", out.Columns[0])
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"created": "2024-01-01 13:14:15"},
	})
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if got.After["next_day"] != "2024-01-02 13:14:15.000000" {
		t.Fatalf("DATE_ADD=%v", got.After["next_day"])
	}
}

func TestTimestampUnitSyntax(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "TIMESTAMPADD(DAY, 1, created) AS plus_day, TIMESTAMPDIFF(MONTH, created, later) AS months",
		Filter:      "TIMESTAMPDIFF(DAY, created, later) >= 1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"created": "2024-01-31 00:00:00", "later": "2024-03-01 00:00:00"},
	})
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if got.After["plus_day"] != "2024-02-01 00:00:00.000000" {
		t.Fatalf("TIMESTAMPADD=%v", got.After["plus_day"])
	}
	if got.After["months"] != int64(1) {
		t.Fatalf("TIMESTAMPDIFF=%v", got.After["months"])
	}
}

func TestCompileRejectsUnknownAndArity(t *testing.T) {
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "NO_SUCH_FUNC(id) AS v",
	}}); err == nil {
		t.Fatal("unknown function should fail compile")
	}
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "MD5(id, name) AS v",
	}}); err == nil {
		t.Fatal("wrong arity should fail compile")
	}
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Filter:      "SHA2(name, 123) = 'x'",
	}}); err == nil {
		t.Fatal("static SHA2 bits should fail compile")
	}
}

func TestIntegerLiteralOverflow(t *testing.T) {
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "9223372036854775808 AS v",
	}}); err == nil {
		t.Fatal("overflow literal should fail")
	}
}

func TestFilterNonFiniteFloat(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Filter:      "amt > 1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"amt": mathInf()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("non-finite compare should not match")
	}
}

func mathInf() float64 {
	return math.Inf(1)
}

func TestTruthyZeroValues(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "IF(amt, 'yes', 'no') AS flag, CASE WHEN amt THEN 'yes' ELSE 'no' END AS c",
		Filter:      "amt",
	}})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "IF(amt, 'yes', 'no') AS flag, CASE WHEN amt THEN 'yes' ELSE 'no' END AS c",
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, amt := range []any{int64(0), float64(0), "0.00"} {
		_, ok, err := set.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
			After: map[string]any{"amt": amt},
		})
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			t.Fatalf("zero %v (%T) should be false", amt, amt)
		}
		got, ok, err := plain.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
			After: map[string]any{"amt": amt},
		})
		if err != nil || !ok || got.After["flag"] != "no" || got.After["c"] != "no" {
			t.Fatalf("IF/CASE zero %v: %#v ok=%v err=%v", amt, got.After, ok, err)
		}
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"amt": "1.50"},
	})
	if err != nil || !ok || got.After["flag"] != "yes" || got.After["c"] != "yes" {
		t.Fatalf("nonzero %#v ok=%v err=%v", got.After, ok, err)
	}
}

func TestGreatestLeastSchema(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(a, b) AS g, LEAST(a, b) AS l, GREATEST(s1, s2) AS gs",
	}})
	if err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "a", Type: "int"},
			{Name: "b", Type: "int"},
			{Name: "s1", Type: "varchar(8)"},
			{Name: "s2", Type: "varchar(8)"},
		},
	})
	if out.Columns[0].Type != "int" || out.Columns[1].Type != "int" {
		t.Fatalf("numeric min/max schema %#v %#v", out.Columns[0], out.Columns[1])
	}
	if out.Columns[2].Type != "text" {
		t.Fatalf("string GREATEST schema %#v", out.Columns[2])
	}
}

func TestDateAddStableDateTime(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "DATE_ADD(created, 1) AS next_day",
	}})
	if err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{{Name: "created", Type: "date"}},
	})
	if out.Columns[0].Type != "datetime(6)" {
		t.Fatalf("DATE_ADD schema %#v", out.Columns[0])
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"created": "2024-01-01"},
	})
	if err != nil || !ok || got.After["next_day"] != "2024-01-02 00:00:00.000000" {
		t.Fatalf("DATE_ADD=%v ok=%v err=%v", got.After["next_day"], ok, err)
	}
}

func TestConditionalCommonTypeCoerce(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "IF(1 = 1, n, d) AS v, COALESCE(n, d) AS c",
	}})
	if err != nil {
		t.Fatal(err)
	}
	_ = set.ProjectTable(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "n", Type: "int"},
			{Name: "d", Type: "decimal(10,2)"},
		},
	})
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"n": int64(3), "d": "1.50"},
	})
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if got.After["v"] != int64(3) && got.After["v"] != "3" {
		t.Fatalf("IF coerced %#v", got.After["v"])
	}
	got, ok, err = set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"n": int64(3), "d": "1.50"},
	})
	if err != nil || !ok {
		t.Fatal(err)
	}
	setFalse, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "IF(1 = 0, n, d) AS v",
	}})
	if err != nil {
		t.Fatal(err)
	}
	_ = setFalse.ProjectTable(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "n", Type: "int"},
			{Name: "d", Type: "decimal(10,2)"},
		},
	})
	got, ok, err = setFalse.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"n": int64(3), "d": "1.50"},
	})
	if err != nil || !ok || (got.After["v"] != "1.5" && got.After["v"] != "1.50") {
		t.Fatalf("ELSE decimal %#v ok=%v err=%v", got.After["v"], ok, err)
	}
}

func TestTruthyIntegerTypes(t *testing.T) {
	zeros := []any{
		int(0), int8(0), int16(0), int32(0), int64(0),
		uint(0), uint8(0), uint16(0), uint32(0), uint64(0),
		float32(0), float64(0), math.NaN(), nil, false,
		"0.00", []byte("0"),
	}
	for _, v := range zeros {
		if functions.Truthy(v) {
			t.Fatalf("Truthy(%v/%T) should be false", v, v)
		}
	}
	trues := []any{
		int(1), int8(1), int16(1), int32(1), int64(1),
		uint(1), uint8(1), uint16(1), uint32(1), uint64(1),
		float32(1.5), float64(1.5), true, "1.50", []byte("1"),
	}
	for _, v := range trues {
		if !functions.Truthy(v) {
			t.Fatalf("Truthy(%v/%T) should be true", v, v)
		}
	}

	plain, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "IF(amt, 'yes', 'no') AS flag, CASE WHEN amt THEN 'yes' ELSE 'no' END AS c, CASE WHEN NOT amt THEN 'zero' ELSE 'nonzero' END AS n",
	}})
	if err != nil {
		t.Fatal(err)
	}
	filtered, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Filter:      "amt",
	}})
	if err != nil {
		t.Fatal(err)
	}
	intZeros := []any{
		int(0), int8(0), int16(0), int32(0), int64(0),
		uint(0), uint8(0), uint16(0), uint32(0), uint64(0),
	}
	intOnes := []any{
		int(1), int8(1), int16(1), int32(1), int64(1),
		uint(1), uint8(1), uint16(1), uint32(1), uint64(1),
	}
	for _, amt := range intZeros {
		got, ok, err := plain.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
			After: map[string]any{"amt": amt},
		})
		if err != nil || !ok || got.After["flag"] != "no" || got.After["c"] != "no" || got.After["n"] != "zero" {
			t.Fatalf("zero %T: %#v ok=%v err=%v", amt, got.After, ok, err)
		}
		_, ok, err = filtered.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
			After: map[string]any{"amt": amt},
		})
		if err != nil || ok {
			t.Fatalf("filter zero %T ok=%v err=%v", amt, ok, err)
		}
	}
	for _, amt := range intOnes {
		got, ok, err := plain.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
			After: map[string]any{"amt": amt},
		})
		if err != nil || !ok || got.After["flag"] != "yes" || got.After["c"] != "yes" || got.After["n"] != "nonzero" {
			t.Fatalf("nonzero %T: %#v ok=%v err=%v", amt, got.After, ok, err)
		}
		_, ok, err = filtered.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
			After: map[string]any{"amt": amt},
		})
		if err != nil || !ok {
			t.Fatalf("filter nonzero %T ok=%v err=%v", amt, ok, err)
		}
	}
}
