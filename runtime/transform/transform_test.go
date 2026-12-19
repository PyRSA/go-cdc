package transform

import (
	"bytes"
	"testing"

	"github.com/PyRSA/go-cdc/common/event"
	"github.com/PyRSA/go-cdc/common/schema"
	"github.com/PyRSA/go-cdc/composer/definition"
)

func TestProjectionFilterAndFirstRule(t *testing.T) {
	set, err := Compile([]definition.Transform{
		{SourceTable: `tests\.users`, Projection: "id, name", Filter: "id > 1 AND name LIKE 'a%'", PrimaryKeys: "id"},
		{SourceTable: `tests\.users`, Projection: "id"},
	})
	if err != nil {
		t.Fatal(err)
	}
	kept, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, Database: "tests", Table: "users",
		SourceDatabase: "tests", SourceTable: "users",
		After: map[string]any{"id": int64(2), "name": "alice", "age": int64(3)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ok || kept.After["age"] != nil && len(kept.Columns) != 2 {
		t.Fatalf("kept %#v ok %v", kept, ok)
	}
	if _, extra := kept.After["age"]; extra {
		t.Fatalf("age leaked: %#v", kept.After)
	}
	if kept.Columns[0] != "id" || kept.Columns[1] != "name" || kept.Keys[0] != "id" {
		t.Fatalf("order %#v keys %#v", kept.Columns, kept.Keys)
	}
	_, ok, err = set.Apply(event.Event{
		Op: event.OpCreate, Database: "tests", Table: "users",
		SourceDatabase: "tests", SourceTable: "users",
		After: map[string]any{"id": int64(1), "name": "alice"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("filter should drop id 1")
	}
}

func TestFilterFallOutRetractsAsDelete(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `tests\.users`,
		Projection:  "id, name, city",
		Filter:      "city = 'hz'",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpUpdate, Database: "tests", Table: "users",
		SourceDatabase: "tests", SourceTable: "users",
		Before: map[string]any{"id": int64(3), "name": "ann", "city": "hz", "amount": "1"},
		After:  map[string]any{"id": int64(3), "name": "ann", "city": "bj", "amount": "1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("fall-out should emit a retract, not drop")
	}
	if got.Op != event.OpDelete {
		t.Fatalf("op=%q want delete", got.Op)
	}
	if got.After != nil {
		t.Fatalf("after should be nil: %#v", got.After)
	}
	if got.Before["city"] != "hz" || got.Before["id"] != int64(3) {
		t.Fatalf("before=%#v", got.Before)
	}
	if _, hasAmount := got.Before["amount"]; hasAmount {
		t.Fatalf("projection should drop amount: %#v", got.Before)
	}
}

func TestFilterFallInEmitsCreate(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `tests\.users`,
		Filter:      "city = 'hz'",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpUpdate, SourceDatabase: "tests", SourceTable: "users",
		Before: map[string]any{"id": int64(2), "city": "sh"},
		After:  map[string]any{"id": int64(2), "city": "hz"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("fall-in should emit create")
	}
	if got.Op != event.OpCreate {
		t.Fatalf("op=%q want create", got.Op)
	}
	if got.Before != nil || got.After["city"] != "hz" {
		t.Fatalf("got %#v", got)
	}
}

func TestFilterStayOutDropsUpdate(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `tests\.users`,
		Filter:      "city = 'hz'",
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err := set.Apply(event.Event{
		Op: event.OpUpdate, SourceDatabase: "tests", SourceTable: "users",
		Before: map[string]any{"id": int64(2), "city": "sh"},
		After:  map[string]any{"id": int64(2), "city": "bj"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("stay-out update should drop")
	}
}

func TestFilterForms(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `t\.t`,
		Filter:      "name = 'a''b' OR age IS NULL OR city IN ('hz', 'sh') OR title LIKE 'go\\_cdc%'",
	}})
	if err != nil {
		t.Fatal(err)
	}
	cases := []map[string]any{
		{"name": "a'b", "age": int64(1), "city": "bj", "title": "x"},
		{"name": "z", "age": nil, "city": "bj", "title": "x"},
		{"name": "z", "age": int64(1), "city": "hz", "title": "x"},
		{"name": "z", "age": int64(1), "city": "bj", "title": "go_cdc-job"},
	}
	for _, row := range cases {
		_, ok, err := set.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "t", SourceTable: "t", After: row,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatalf("dropped %#v", row)
		}
	}
}

func TestUnknownProjectionColumn(t *testing.T) {
	set, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Projection: "id, missing"}})
	if err != nil {
		t.Fatal(err)
	}
	err = set.Validate("db", "t", []string{"id", "name"})
	if err == nil || !contains(err.Error(), "missing") {
		t.Fatal(err)
	}
}

func TestDecimalCompare(t *testing.T) {
	set, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Filter: "amount >= 10"}})
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"amount": "10.50"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("decimal string should compare numerically")
	}
}

func TestProjectTableDropsIndexOnMissingColumn(t *testing.T) {
	set, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Projection: "id, name"}})
	if err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(schema.Table{
		Database: "db", Table: "t", Comment: "tbl", Charset: "utf8mb4",
		Columns: []schema.Column{
			{Name: "id", Type: "int"},
			{Name: "name", Type: "varchar(8)"},
			{Name: "extra", Type: "int"},
		},
		PrimaryKeys: []string{"id"},
		Indexes: []schema.Index{
			{Name: "idx_name", Columns: []string{"name"}},
			{Name: "idx_extra", Columns: []string{"extra"}},
		},
	})
	if out.Comment != "tbl" || out.Charset != "utf8mb4" {
		t.Fatalf("meta %#v", out)
	}
	if len(out.Columns) != 2 || len(out.Indexes) != 1 || out.Indexes[0].Name != "idx_name" {
		t.Fatalf("%#v", out)
	}
}

func TestGreatestLeastStaticTypes(t *testing.T) {
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(1, 'abc') AS result",
	}}); err == nil {
		t.Fatal("GREATEST(1, 'abc') should fail at compile")
	}
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "LEAST('abc', 1) AS result",
	}}); err == nil {
		t.Fatal("LEAST('abc', 1) should fail at compile")
	}
	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(1, NULL, 'abc') AS result",
	}}); err == nil {
		t.Fatal("known conflict must not be hidden by NULL")
	}

	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(int_col, varchar_col) AS result",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := set.ValidateSchema(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "int_col", Type: "int"},
			{Name: "varchar_col", Type: "varchar(8)"},
		},
	}); err == nil {
		t.Fatal("ValidateSchema should reject int/varchar GREATEST")
	}

	set, err = Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "LEAST(decimal_col, double_col) AS result",
	}})
	if err != nil {
		t.Fatal(err)
	}
	table := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "decimal_col", Type: "decimal(10,2)"},
			{Name: "double_col", Type: "double"},
		},
	}
	if err := set.ValidateSchema(table); err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(table)
	if out.Columns[0].Type != "double" {
		t.Fatalf("LEAST decimal/double schema %#v", out.Columns[0])
	}

	set, err = Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(str1, str2) AS result",
	}})
	if err != nil {
		t.Fatal(err)
	}
	strTable := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "str1", Type: "varchar(8)"},
			{Name: "str2", Type: "varchar(8)"},
		},
	}
	if err := set.ValidateSchema(strTable); err != nil {
		t.Fatal(err)
	}
	out = set.ProjectTable(strTable)
	if out.Columns[0].Type != "text" {
		t.Fatalf("string GREATEST schema %#v", out.Columns[0])
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"str1": "a", "str2": "b"},
	})
	if err != nil || !ok || got.After["result"] != "b" {
		t.Fatalf("string GREATEST=%v ok=%v err=%v", got.After["result"], ok, err)
	}

	set, err = Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(n, missing) AS result, LEAST(1, NULL) AS lit",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := set.ValidateSchema(schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{{Name: "n", Type: "int"}},
	}); err != nil {
		t.Fatalf("unknown/NULL should not false-fail: %v", err)
	}

	set, err = Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(a, b) AS result",
	}})
	if err != nil {
		t.Fatal(err)
	}
	numTable := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "a", Type: "int"},
			{Name: "b", Type: "bigint"},
		},
	}
	if err := set.ValidateSchema(numTable); err != nil {
		t.Fatal(err)
	}
	got, ok, err = set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"a": int64(1), "b": int64(3)},
	})
	if err != nil || !ok || got.After["result"] != int64(3) {
		t.Fatalf("numeric GREATEST=%v ok=%v err=%v", got.After["result"], ok, err)
	}
}

func TestGreatestLeastStringLexicographic(t *testing.T) {
	cases := []struct {
		expr string
		want string
	}{
		{"GREATEST('2', '10')", "2"},
		{"LEAST('2', '10')", "10"},
		{"GREATEST('10', '2')", "2"},
		{"LEAST('10', '2')", "10"},
		{"GREATEST('apple', 'banana')", "banana"},
		{"LEAST('apple', 'banana')", "apple"},
		{"GREATEST('1.50', '1.9')", "1.9"},
		{"LEAST('1.50', '1.9')", "1.50"},
		{"GREATEST('-2', '-10')", "-2"},
		{"LEAST('-2', '-10')", "-10"},
		{"GREATEST('2', NULL)", ""},
		{"LEAST(NULL, '10')", ""},
	}
	for _, tc := range cases {
		set, err := Compile([]definition.Transform{{
			SourceTable: `db\.t`,
			Projection:  tc.expr + " AS result",
		}})
		if err != nil {
			t.Fatalf("%s compile: %v", tc.expr, err)
		}
		table := schema.Table{Database: "db", Table: "t", Columns: []schema.Column{{Name: "id", Type: "int"}}}
		if err := set.ValidateSchema(table); err != nil {
			t.Fatalf("%s schema: %v", tc.expr, err)
		}
		out := set.ProjectTable(table)
		if out.Columns[0].Type != "text" {
			t.Fatalf("%s schema %#v", tc.expr, out.Columns[0])
		}
		got, ok, err := set.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
			After: map[string]any{"id": int64(1)},
		})
		if tc.want == "" {
			if err != nil || !ok || got.After["result"] != nil {
				t.Fatalf("%s=%v ok=%v err=%v want NULL", tc.expr, got.After["result"], ok, err)
			}
			continue
		}
		if err != nil || !ok || got.After["result"] != tc.want {
			t.Fatalf("%s=%#v ok=%v err=%v want %q", tc.expr, got.After["result"], ok, err, tc.want)
		}
	}
}

func TestGreatestLeastVarcharColumns(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(str1, str2) AS g, LEAST(str1, str2) AS l",
	}})
	if err != nil {
		t.Fatal(err)
	}
	table := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "str1", Type: "varchar(8)"},
			{Name: "str2", Type: "varchar(8)"},
		},
	}
	if err := set.ValidateSchema(table); err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(table)
	if out.Columns[0].Type != "text" || out.Columns[1].Type != "text" {
		t.Fatalf("varchar GREATEST/LEAST schema %#v %#v", out.Columns[0], out.Columns[1])
	}
	for _, row := range []map[string]any{
		{"str1": "2", "str2": "10"},
		{"str1": "10", "str2": "2"},
		{"str1": []byte("2"), "str2": []byte("10")},
	} {
		got, ok, err := set.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t", After: row,
		})
		if err != nil || !ok || got.After["g"] != "2" || got.After["l"] != "10" {
			t.Fatalf("varchar row %#v GREATEST=%#v LEAST=%#v ok=%v err=%v", row, got.After["g"], got.After["l"], ok, err)
		}
	}

	textSet, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(str1, str2) AS g, LEAST(str1, str2) AS l",
	}})
	if err != nil {
		t.Fatal(err)
	}
	textTable := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "str1", Type: "text"},
			{Name: "str2", Type: "longtext"},
		},
	}
	if err := textSet.ValidateSchema(textTable); err != nil {
		t.Fatal(err)
	}
	_ = textSet.ProjectTable(textTable)
	got, ok, err := textSet.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"str1": []byte("2"), "str2": []byte("10")},
	})
	if err != nil || !ok || got.After["g"] != "2" || got.After["l"] != "10" {
		t.Fatalf("text []byte GREATEST=%#v LEAST=%#v ok=%v err=%v", got.After["g"], got.After["l"], ok, err)
	}
}

func TestGreatestLeastNumericUnchanged(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(2, 10) AS g1, LEAST(2, 10) AS l1, GREATEST(1.50, 1.9) AS g2, LEAST(-2, -10) AS l2",
	}})
	if err != nil {
		t.Fatal(err)
	}
	table := schema.Table{Database: "db", Table: "t", Columns: []schema.Column{{Name: "id", Type: "int"}}}
	if err := set.ValidateSchema(table); err != nil {
		t.Fatal(err)
	}
	_ = set.ProjectTable(table)
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"id": int64(1)},
	})
	if err != nil || !ok {
		t.Fatalf("numeric literals ok=%v err=%v", ok, err)
	}
	if got.After["g1"] != int64(10) || got.After["l1"] != int64(2) {
		t.Fatalf("int GREATEST/LEAST %#v %#v", got.After["g1"], got.After["l1"])
	}
	if got.After["g2"] != "1.9" && got.After["g2"] != 1.9 {
		t.Fatalf("decimal GREATEST %#v", got.After["g2"])
	}
	if got.After["l2"] != int64(-10) && got.After["l2"] != "-10" {
		t.Fatalf("decimal LEAST %#v", got.After["l2"])
	}

	colSet, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(i, b) AS gi, LEAST(d, f) AS lf, GREATEST(d1, d2) AS gd",
	}})
	if err != nil {
		t.Fatal(err)
	}
	colTable := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "i", Type: "int"},
			{Name: "b", Type: "bigint"},
			{Name: "d", Type: "decimal(10,2)"},
			{Name: "f", Type: "double"},
			{Name: "d1", Type: "decimal(10,2)"},
			{Name: "d2", Type: "decimal(10,2)"},
		},
	}
	if err := colSet.ValidateSchema(colTable); err != nil {
		t.Fatal(err)
	}
	out := colSet.ProjectTable(colTable)
	if out.Columns[0].Type != "bigint" || out.Columns[1].Type != "double" || out.Columns[2].Type != "decimal(38,18)" {
		t.Fatalf("numeric column schema %#v", out.Columns)
	}
	got, ok, err = colSet.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{
			"i": int64(2), "b": int64(10),
			"d": "1.50", "f": "1.9",
			"d1": "2", "d2": "10",
		},
	})
	if err != nil || !ok {
		t.Fatalf("numeric columns ok=%v err=%v", ok, err)
	}
	if got.After["gi"] != int64(10) {
		t.Fatalf("int/bigint GREATEST %#v", got.After["gi"])
	}
	if got.After["lf"] != 1.5 && got.After["lf"] != "1.5" && got.After["lf"] != "1.50" {
		t.Fatalf("decimal/double LEAST %#v", got.After["lf"])
	}
	if got.After["gd"] != int64(10) && got.After["gd"] != "10" {
		t.Fatalf("decimal columns must stay numeric, got %#v", got.After["gd"])
	}
}

func TestGreatestLeastBinaryNotString(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(b1, b2) AS result",
	}})
	if err != nil {
		t.Fatal(err)
	}
	table := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "b1", Type: "varbinary(8)"},
			{Name: "b2", Type: "blob"},
		},
	}
	if err := set.ValidateSchema(table); err != nil {
		t.Fatal(err)
	}
	out := set.ProjectTable(table)
	if out.Columns[0].Type != "longblob" {
		t.Fatalf("binary GREATEST schema %#v", out.Columns[0])
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"b1": []byte("2"), "b2": []byte("10")},
	})
	if err != nil || !ok {
		t.Fatalf("binary GREATEST ok=%v err=%v", ok, err)
	}
	if got.After["result"] == "2" {
		t.Fatalf("TypeBinary must not use TypeString comparison, got %#v", got.After["result"])
	}
	raw, ok := got.After["result"].([]byte)
	if !ok || !bytes.Equal(raw, []byte("10")) {
		t.Fatalf("binary GREATEST %#v", got.After["result"])
	}

	if _, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST('2', 10) AS result",
	}}); err == nil {
		t.Fatal("numeric-looking string mixed with integer must still fail")
	}
}

func TestGreatestLeastUnknownWithoutValidateSchema(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(unknown_a, unknown_b) AS result",
	}})
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"unknown_a": "2", "unknown_b": "10"},
	})
	if err == nil || ok {
		t.Fatalf("Apply without ValidateSchema must fail closed, ok=%v err=%v", ok, err)
	}
	if !contains(err.Error(), "static type") {
		t.Fatalf("Apply without ValidateSchema error=%v", err)
	}

	strSet, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(str1, str2) AS result",
	}})
	if err != nil {
		t.Fatal(err)
	}
	strTable := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "str1", Type: "varchar(8)"},
			{Name: "str2", Type: "varchar(8)"},
		},
	}
	if err := strSet.ValidateSchema(strTable); err != nil {
		t.Fatal(err)
	}
	got, ok, err := strSet.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"str1": "2", "str2": "10"},
	})
	if err != nil || !ok || got.After["result"] != "2" {
		t.Fatalf("validated string GREATEST=%v ok=%v err=%v", got.After["result"], ok, err)
	}

	numSet, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "GREATEST(n1, n2) AS result",
	}})
	if err != nil {
		t.Fatal(err)
	}
	numTable := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "n1", Type: "decimal(10,2)"},
			{Name: "n2", Type: "decimal(10,2)"},
		},
	}
	if err := numSet.ValidateSchema(numTable); err != nil {
		t.Fatal(err)
	}
	got, ok, err = numSet.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"n1": "2", "n2": "10"},
	})
	if err != nil || !ok || (got.After["result"] != "10" && got.After["result"] != int64(10)) {
		t.Fatalf("validated decimal GREATEST=%v ok=%v err=%v", got.After["result"], ok, err)
	}
}

func TestNumericLiteralUnchangedOutsideLike(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "0123 AS n, -0123 AS m, 1.50 AS d",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"id": int64(1)},
	})
	if err != nil || !ok {
		t.Fatalf("numeric projection ok=%v err=%v", ok, err)
	}
	if got.After["n"] != int64(123) {
		t.Fatalf("0123 projection=%#v", got.After["n"])
	}
	if got.After["m"] != int64(-123) && got.After["m"] != "-123" {
		t.Fatalf("-0123 projection=%#v", got.After["m"])
	}
	if got.After["d"] != "1.50" && got.After["d"] != "1.5" {
		t.Fatalf("1.50 projection=%#v", got.After["d"])
	}
}

func TestLikeCompileRules(t *testing.T) {
	mustCompile := func(filter string) {
		t.Helper()
		if _, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Filter: filter}}); err != nil {
			t.Fatalf("%s: %v", filter, err)
		}
	}
	mustFail := func(filter, part string) {
		t.Helper()
		_, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Filter: filter}})
		if err == nil {
			t.Fatalf("%s should fail compile", filter)
		}
		if part != "" && !contains(err.Error(), part) {
			t.Fatalf("%s error=%v", filter, err)
		}
	}
	mustCompile("name LIKE 'abc%'")
	mustCompile("name LIKE 'go\\_cdc%'")
	mustCompile("name LIKE 123")
	mustCompile("name LIKE 0123")
	mustCompile("name LIKE 1.50")
	mustCompile("name LIKE -123")
	mustCompile("name LIKE -0123")
	mustCompile("name LIKE +123")
	mustCompile("name LIKE numeric_col")
	mustCompile("name LIKE binary_col")
	mustFail("name LIKE NULL", "LIKE")
	mustFail("name LIKE TRUE", "LIKE")
}

func TestLikeValidateSchema(t *testing.T) {
	compile := func(filter string) *Set {
		t.Helper()
		set, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Filter: filter}})
		if err != nil {
			t.Fatal(err)
		}
		return set
	}
	table := func(cols ...schema.Column) schema.Table {
		return schema.Table{Database: "db", Table: "t", Columns: cols}
	}
	ok := func(filter string, cols ...schema.Column) {
		t.Helper()
		if err := compile(filter).ValidateSchema(table(cols...)); err != nil {
			t.Fatalf("%s: %v", filter, err)
		}
	}
	fail := func(filter string, cols ...schema.Column) {
		t.Helper()
		err := compile(filter).ValidateSchema(table(cols...))
		if err == nil {
			t.Fatalf("%s should fail ValidateSchema", filter)
		}
		if !contains(err.Error(), "LIKE") {
			t.Fatalf("%s error=%v", filter, err)
		}
	}
	varchar := schema.Column{Name: "name", Type: "varchar(16)"}
	text := schema.Column{Name: "body", Type: "text"}
	ok("name LIKE pat", varchar, schema.Column{Name: "pat", Type: "varchar(16)"})
	ok("body LIKE 'a%'", text)
	ok("name LIKE body", varchar, text)
	ok("body LIKE pat", text, schema.Column{Name: "pat", Type: "text"})
	ok("n LIKE '123'", schema.Column{Name: "n", Type: "int"})
	fail("name LIKE blob_col", varchar, schema.Column{Name: "blob_col", Type: "blob"})
	fail("name LIKE n", varchar, schema.Column{Name: "n", Type: "int"})
	fail("name LIKE d", varchar, schema.Column{Name: "d", Type: "decimal(10,2)"})
	fail("name LIKE missing_pat", varchar)
}

func TestLikeApplyCompatibility(t *testing.T) {
	apply := func(filter string, table schema.Table, row map[string]any) (bool, error) {
		t.Helper()
		set, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Filter: filter}})
		if err != nil {
			t.Fatal(err)
		}
		if err := set.ValidateSchema(table); err != nil {
			t.Fatal(err)
		}
		_ = set.ProjectTable(table)
		_, ok, err := set.Apply(event.Event{
			Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t", After: row,
		})
		return ok, err
	}
	strTable := schema.Table{
		Database: "db", Table: "t",
		Columns: []schema.Column{
			{Name: "name", Type: "varchar(16)"},
			{Name: "body", Type: "text"},
			{Name: "pat", Type: "text"},
			{Name: "blob_col", Type: "blob"},
			{Name: "n", Type: "int"},
		},
	}
	ok, err := apply("name LIKE 'a%'", strTable, map[string]any{"name": "alice"})
	if err != nil || !ok {
		t.Fatalf("plain LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 'A%'", strTable, map[string]any{"name": "alice"})
	if err != nil || ok {
		t.Fatalf("LIKE must stay case-sensitive ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 'a_ice'", strTable, map[string]any{"name": "alice"})
	if err != nil || !ok {
		t.Fatalf("_ LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 'go\\_cdc%'", strTable, map[string]any{"name": "go_cdc-job"})
	if err != nil || !ok {
		t.Fatalf("escaped LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 'al%'", strTable, map[string]any{"name": "xxalice"})
	if err != nil || ok {
		t.Fatalf("LIKE must stay anchored ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 123", strTable, map[string]any{"name": "123"})
	if err != nil || !ok {
		t.Fatalf("numeric literal LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 123", strTable, map[string]any{"name": "1234"})
	if err != nil || ok {
		t.Fatalf("numeric literal LIKE must use string pattern ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 1.50", strTable, map[string]any{"name": "1.50"})
	if err != nil || !ok {
		t.Fatalf("decimal literal LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 1.50", strTable, map[string]any{"name": "1.5"})
	if err != nil || ok {
		t.Fatalf("decimal literal LIKE must keep original text ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 0123", strTable, map[string]any{"name": "0123"})
	if err != nil || !ok {
		t.Fatalf("leading-zero LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 0123", strTable, map[string]any{"name": "123"})
	if err != nil || ok {
		t.Fatalf("leading-zero LIKE must keep original text ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE -123", strTable, map[string]any{"name": "-123"})
	if err != nil || !ok {
		t.Fatalf("negative literal LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE -0123", strTable, map[string]any{"name": "-0123"})
	if err != nil || !ok {
		t.Fatalf("negative leading-zero LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE -0123", strTable, map[string]any{"name": "-123"})
	if err != nil || ok {
		t.Fatalf("negative leading-zero LIKE must keep original text ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE +123", strTable, map[string]any{"name": "+123"})
	if err != nil || !ok {
		t.Fatalf("baseline signed literal LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("body LIKE 'a%'", strTable, map[string]any{"body": "alice"})
	if err != nil || !ok {
		t.Fatalf("TEXT string LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("body LIKE 'a%'", strTable, map[string]any{"body": []byte("alice")})
	if err != nil || !ok {
		t.Fatalf("TEXT []byte LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE pat", strTable, map[string]any{"name": "alice", "pat": "a%"})
	if err != nil || !ok {
		t.Fatalf("TEXT string pattern ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE pat", strTable, map[string]any{"name": "alice", "pat": []byte("a%")})
	if err != nil || !ok {
		t.Fatalf("TEXT []byte pattern ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE 'a%'", strTable, map[string]any{"name": nil})
	if err != nil || ok {
		t.Fatalf("NULL left LIKE ok=%v err=%v", ok, err)
	}
	ok, err = apply("name LIKE pat", strTable, map[string]any{"name": "alice", "pat": nil})
	if err != nil || ok {
		t.Fatalf("NULL dynamic pattern ok=%v err=%v", ok, err)
	}
	ok, err = apply("n LIKE '12%'", strTable, map[string]any{"n": int64(123)})
	if err != nil || !ok {
		t.Fatalf("numeric left LIKE ok=%v err=%v", ok, err)
	}
	blobSet, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Filter: "name LIKE blob_col"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := blobSet.ValidateSchema(strTable); err == nil {
		t.Fatal("BLOB pattern must fail ValidateSchema")
	} else if !contains(err.Error(), "LIKE") {
		t.Fatalf("BLOB pattern error=%v", err)
	}
	_, _, err = blobSet.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"name": "alice", "blob_col": []byte("a%")},
	})
	if err == nil {
		t.Fatal("BLOB pattern must fail Apply")
	}
	set, err := Compile([]definition.Transform{{SourceTable: `db\.t`, Filter: "name LIKE pat"}})
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err = set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "t",
		After: map[string]any{"name": "alice", "pat": "a%"},
	})
	if err == nil || ok {
		t.Fatalf("unknown pattern type must fail closed ok=%v err=%v", ok, err)
	}
}

func TestSourceColumnsReadsComputedRefsNotAliases(t *testing.T) {
	available := []string{"id", "name", "city", "c_tinyint"}
	upper, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "UPPER(name) AS name_upper",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got := upper.SourceColumns("db", "t", available)
	if !sameColumns(got, []string{"name"}) {
		t.Fatalf("UPPER alias columns %#v", got)
	}
	if upper.ProjectedColumns("db", "t")[0] != "name_upper" {
		t.Fatalf("ProjectedColumns should keep output alias: %#v", upper.ProjectedColumns("db", "t"))
	}

	cast, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "CAST(c_tinyint AS TINYINT) AS v_tinyint",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got = cast.SourceColumns("db", "t", available)
	if !sameColumns(got, []string{"c_tinyint"}) {
		t.Fatalf("CAST alias columns %#v", got)
	}
}

func TestSourceColumnsIncludesUnprojectedFilterColumn(t *testing.T) {
	set, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "id, UPPER(name) AS name_upper",
		Filter:      "city = 'hz'",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got := set.SourceColumns("db", "t", []string{"ID", "Name", "City", "note"})
	if !sameColumns(got, []string{"ID", "Name", "City"}) {
		t.Fatalf("filter source columns %#v", got)
	}
}

func TestSourceColumnsKeepsPhysicalProjectionAndStar(t *testing.T) {
	available := []string{"id", "name", "city"}
	physical, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "id, name",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got := physical.SourceColumns("db", "t", available)
	if !sameColumns(got, []string{"id", "name"}) {
		t.Fatalf("physical projection %#v", got)
	}

	star, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Projection:  "*",
		Filter:      "city = 'hz'",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if star.SourceColumns("db", "t", available) != nil {
		t.Fatalf("star projection must keep every column")
	}

	omitted, err := Compile([]definition.Transform{{
		SourceTable: `db\.t`,
		Filter:      "city = 'hz'",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if omitted.SourceColumns("db", "t", available) != nil {
		t.Fatalf("omitted projection must keep every column")
	}
}

func TestProjectionAndFilterReferences(t *testing.T) {
	rename, err := Compile([]definition.Transform{{
		SourceTable: `db\.users`,
		Projection:  "id, name AS customer_name",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !sameColumns(rename.ProjectedColumns("db", "users"), []string{"id", "customer_name"}) {
		t.Fatalf("rename output %#v", rename.ProjectedColumns("db", "users"))
	}
	if !sameColumns(rename.ProjectionReferences("db", "users"), []string{"id", "name"}) {
		t.Fatalf("rename refs %#v", rename.ProjectionReferences("db", "users"))
	}
	if !sameColumns(rename.SourceColumns("db", "users", []string{"id", "name", "age"}), []string{"id", "name"}) {
		t.Fatalf("rename source %#v", rename.SourceColumns("db", "users", []string{"id", "name", "age"}))
	}

	hash, err := Compile([]definition.Transform{{
		SourceTable: `db\.users`,
		Projection:  "id, md5(name) AS name_hash",
		Filter:      "age > 1 AND name <> ''",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if !sameColumns(hash.ProjectedColumns("db", "users"), []string{"id", "name_hash"}) {
		t.Fatalf("hash output %#v", hash.ProjectedColumns("db", "users"))
	}
	if !sameColumns(hash.ProjectionReferences("db", "users"), []string{"id", "name"}) {
		t.Fatalf("hash refs %#v", hash.ProjectionReferences("db", "users"))
	}
	if !sameColumns(hash.FilterReferences("db", "users"), []string{"age", "name"}) {
		t.Fatalf("filter refs %#v", hash.FilterReferences("db", "users"))
	}
	if !sameColumns(hash.SourceColumns("db", "users", []string{"id", "name", "age"}), []string{"id", "name", "age"}) {
		t.Fatalf("hash source %#v", hash.SourceColumns("db", "users", []string{"id", "name", "age"}))
	}
	if hash.IdentityProjection("db", "users") {
		t.Fatal("computed projection must not be treated as identity")
	}
}

func TestValidateSchemaCachesMatchedTableOnly(t *testing.T) {
	set, err := Compile([]definition.Transform{
		{SourceTable: `db\.users`, Projection: "id, UPPER(name) AS name_upper"},
		{SourceTable: `db\.orders`, Projection: "id, amount"},
	})
	if err != nil {
		t.Fatal(err)
	}
	users := schema.Table{
		Database: "db", Table: "users",
		Columns: []schema.Column{{Name: "id", Type: "int"}, {Name: "name", Type: "varchar(8)"}},
	}
	if err := set.ValidateSchema(users); err != nil {
		t.Fatal(err)
	}
	if set.schemaCols("db", "users") == nil {
		t.Fatal("matched table must be cached by ValidateSchema")
	}
	_ = set.ProjectTable(schema.Table{
		Database: "db", Table: "other",
		Columns: []schema.Column{{Name: "id", Type: "int"}},
	})
	if set.schemaCols("db", "other") != nil {
		t.Fatal("unmatched ProjectTable must not cache schema")
	}
	out := set.ProjectTable(users)
	if len(out.Columns) != 2 || out.Columns[1].Name != "name_upper" {
		t.Fatalf("projected %#v", out.Columns)
	}
	got, ok, err := set.Apply(event.Event{
		Op: event.OpCreate, SourceDatabase: "db", SourceTable: "users",
		After: map[string]any{"id": int64(1), "name": "ann"},
	})
	if err != nil || !ok || got.After["name_upper"] != "ANN" {
		t.Fatalf("apply after ValidateSchema %#v ok=%v err=%v", got, ok, err)
	}
	orders := schema.Table{
		Database: "db", Table: "orders",
		Columns: []schema.Column{{Name: "id", Type: "int"}, {Name: "amount", Type: "int"}},
	}
	if err := set.ValidateSchema(orders); err != nil {
		t.Fatal(err)
	}
	if set.schemaCols("db", "users") == nil || set.schemaCols("db", "orders") == nil {
		t.Fatal("each matched table keeps its own schema cache")
	}
}

func sameColumns(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func contains(s, part string) bool {
	return len(s) >= len(part) && (s == part || len(part) == 0 || index(s, part) >= 0)
}

func index(s, part string) int {
	for i := 0; i+len(part) <= len(s); i++ {
		if s[i:i+len(part)] == part {
			return i
		}
	}
	return -1
}
