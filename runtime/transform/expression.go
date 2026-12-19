package transform

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/PyRSA/go-cdc/common/schema"
	"github.com/PyRSA/go-cdc/runtime/transform/functions"
)

type node interface {
	eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error)
	infer(cols map[string]schema.Column) functions.Type
	refs() []string
}

type litNode struct {
	value any
	typ   functions.Type
}

func (n litNode) eval(functions.Context, map[string]any, map[string]schema.Column) (any, error) {
	return n.value, nil
}
func (n litNode) infer(map[string]schema.Column) functions.Type {
	if n.typ != functions.TypeUnknown {
		return n.typ
	}
	switch n.value.(type) {
	case nil:
		return functions.TypeUnknown
	case bool:
		return functions.TypeBoolean
	case int64:
		return functions.TypeBigInt
	case string:
		return functions.TypeString
	}
	return functions.TypeString
}
func (n litNode) refs() []string { return nil }

type colNode struct{ name string }

func (n colNode) eval(_ functions.Context, row map[string]any, _ map[string]schema.Column) (any, error) {
	value, _ := lookup(row, n.name)
	return value, nil
}
func (n colNode) infer(cols map[string]schema.Column) functions.Type {
	if column, ok := cols[strings.ToLower(n.name)]; ok {
		return schemaType(column.Type)
	}
	return functions.TypeUnknown
}
func (n colNode) refs() []string { return []string{n.name} }

type unaryNode struct {
	op    string
	inner node
}

func (n unaryNode) eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error) {
	value, err := n.inner.eval(ctx, row, cols)
	if err != nil {
		return nil, err
	}
	switch n.op {
	case "NOT":
		if value == nil {
			return nil, nil
		}
		return !asFilterBool(value), nil
	case "-":
		if value == nil {
			return nil, nil
		}
		return functions.Arith("-", int64(0), value)
	default:
		return nil, fmt.Errorf("unknown unary operator %s", n.op)
	}
}
func (n unaryNode) infer(cols map[string]schema.Column) functions.Type {
	if n.op == "NOT" {
		return functions.TypeBoolean
	}
	return n.inner.infer(cols)
}
func (n unaryNode) refs() []string { return n.inner.refs() }

type binaryNode struct {
	op          string
	left, right node
}

func (n binaryNode) eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error) {
	switch n.op {
	case "AND":
		left, err := n.left.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if left != nil && !asFilterBool(left) {
			return false, nil
		}
		right, err := n.right.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if left == nil || right == nil {
			if left != nil && !asFilterBool(left) || right != nil && !asFilterBool(right) {
				return false, nil
			}
			return nil, nil
		}
		return asFilterBool(left) && asFilterBool(right), nil
	case "OR":
		left, err := n.left.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if left != nil && asFilterBool(left) {
			return true, nil
		}
		right, err := n.right.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if left == nil || right == nil {
			if left != nil && asFilterBool(left) || right != nil && asFilterBool(right) {
				return true, nil
			}
			return nil, nil
		}
		return asFilterBool(left) || asFilterBool(right), nil
	}
	left, err := n.left.eval(ctx, row, cols)
	if err != nil {
		return nil, err
	}
	right, err := n.right.eval(ctx, row, cols)
	if err != nil {
		return nil, err
	}
	switch n.op {
	case "+", "-", "*", "/", "%":
		return functions.Arith(n.op, left, right)
	case "LIKE":
		if left == nil || right == nil {
			return false, nil
		}
		subject, err := likeSubject(left, n.left.infer(cols))
		if err != nil {
			return nil, err
		}
		pattern, err := likePattern(right, n.right.infer(cols))
		if err != nil {
			return nil, err
		}
		return like(subject, pattern), nil
	case "REGEXP", "RLIKE":
		if left == nil || right == nil {
			return nil, nil
		}
		return functions.Call(ctx, "REGEXP_LIKE", []any{left, right})
	default:
		if n.op != "IS NULL" && n.op != "IS NOT NULL" && (left == nil || right == nil) {
			return false, nil
		}
		return compare(left, right, n.op), nil
	}
}
func (n binaryNode) infer(cols map[string]schema.Column) functions.Type {
	switch n.op {
	case "AND", "OR", "LIKE", "REGEXP", "RLIKE", "=", "==", "!=", "<>", "<", ">", "<=", ">=":
		return functions.TypeBoolean
	case "/":
		return functions.TypeDecimal
	default:
		left := n.left.infer(cols)
		right := n.right.infer(cols)
		if left == functions.TypeDouble || right == functions.TypeDouble {
			return functions.TypeDouble
		}
		if left == functions.TypeDecimal || right == functions.TypeDecimal {
			return functions.TypeDecimal
		}
		return functions.TypeBigInt
	}
}
func (n binaryNode) refs() []string { return append(n.left.refs(), n.right.refs()...) }

type isNullNode struct {
	inner node
	not   bool
}

func (n isNullNode) eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error) {
	value, err := n.inner.eval(ctx, row, cols)
	if err != nil {
		return nil, err
	}
	isNull := value == nil
	if n.not {
		return !isNull, nil
	}
	return isNull, nil
}
func (n isNullNode) infer(map[string]schema.Column) functions.Type { return functions.TypeBoolean }
func (n isNullNode) refs() []string                                { return n.inner.refs() }

type inNode struct {
	inner node
	list  []node
}

func (n inNode) eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error) {
	value, err := n.inner.eval(ctx, row, cols)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return false, nil
	}
	for _, item := range n.list {
		candidate, err := item.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if candidate != nil && equal(value, candidate) {
			return true, nil
		}
	}
	return false, nil
}
func (n inNode) infer(map[string]schema.Column) functions.Type { return functions.TypeBoolean }
func (n inNode) refs() []string {
	out := n.inner.refs()
	for _, item := range n.list {
		out = append(out, item.refs()...)
	}
	return out
}

type callNode struct {
	name string
	args []node
}

func (n callNode) eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error) {
	switch strings.ToUpper(n.name) {
	case "IF":
		if len(n.args) != 3 {
			return nil, fmt.Errorf("IF expects 3 arguments")
		}
		cond, err := n.args[0].eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		var value any
		if cond != nil && asFilterBool(cond) {
			value, err = n.args[1].eval(ctx, row, cols)
		} else {
			value, err = n.args[2].eval(ctx, row, cols)
		}
		if err != nil {
			return nil, err
		}
		return coerceCommon(ctx, value, n.infer(nil))
	case "COALESCE":
		if len(n.args) == 0 {
			return nil, fmt.Errorf("COALESCE expects at least 1 argument")
		}
		for _, arg := range n.args {
			value, err := arg.eval(ctx, row, cols)
			if err != nil {
				return nil, err
			}
			if value != nil {
				return coerceCommon(ctx, value, n.infer(nil))
			}
		}
		return nil, nil
	case "IFNULL":
		if len(n.args) != 2 {
			return nil, fmt.Errorf("IFNULL expects 2 arguments")
		}
		value, err := n.args[0].eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if value != nil {
			return coerceCommon(ctx, value, n.infer(nil))
		}
		value, err = n.args[1].eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		return coerceCommon(ctx, value, n.infer(nil))
	case "NULLIF":
		if len(n.args) != 2 {
			return nil, fmt.Errorf("NULLIF expects 2 arguments")
		}
		left, err := n.args[0].eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		right, err := n.args[1].eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if left != nil && right != nil && equal(left, right) {
			return nil, nil
		}
		return left, nil
	}
	values := make([]any, len(n.args))
	for i, arg := range n.args {
		value, err := arg.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		values[i] = value
	}
	switch strings.ToUpper(n.name) {
	case "GREATEST", "LEAST":
		return functions.GreatestLeast(n.name, values, n.infer(cols))
	}
	return functions.Call(ctx, n.name, values)
}
func (n callNode) infer(cols map[string]schema.Column) functions.Type {
	switch strings.ToUpper(n.name) {
	case "IF":
		if len(n.args) != 3 {
			return functions.TypeUnknown
		}
		t, _ := unifyTypes(n.args[1].infer(cols), n.args[2].infer(cols))
		return t
	case "COALESCE", "IFNULL":
		return unifyArgTypes(n.args, cols)
	case "NULLIF":
		if len(n.args) == 0 {
			return functions.TypeUnknown
		}
		return n.args[0].infer(cols)
	case "DATE_ADD":
		return functions.TypeTimestamp
	case "GREATEST", "LEAST":
		return inferMinMax(n.args, cols)
	}
	if fn, ok := functions.Lookup(n.name); ok {
		return fn.ReturnType
	}
	return functions.TypeUnknown
}

func inferMinMax(args []node, cols map[string]schema.Column) functions.Type {
	types := make([]functions.Type, len(args))
	for i, arg := range args {
		types[i] = arg.infer(cols)
	}
	out, err := unifyTypeList(types)
	if err != nil {
		return functions.TypeUnknown
	}
	return out
}

func coerceCommon(ctx functions.Context, value any, t functions.Type) (any, error) {
	if value == nil || t == functions.TypeUnknown {
		return value, nil
	}
	return functions.Coerce(ctx, value, t)
}
func (n callNode) refs() []string {
	var out []string
	for _, arg := range n.args {
		out = append(out, arg.refs()...)
	}
	return out
}

type caseNode struct {
	operand node
	whens   []whenClause
	els     node
}

type whenClause struct {
	when node
	then node
}

func (n caseNode) eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error) {
	var operand any
	var err error
	if n.operand != nil {
		operand, err = n.operand.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
	}
	for _, clause := range n.whens {
		if n.operand != nil {
			value, err := clause.when.eval(ctx, row, cols)
			if err != nil {
				return nil, err
			}
			if operand != nil && value != nil && equal(operand, value) {
				out, err := clause.then.eval(ctx, row, cols)
				if err != nil {
					return nil, err
				}
				return coerceCommon(ctx, out, n.infer(nil))
			}
			continue
		}
		cond, err := clause.when.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if cond != nil && asFilterBool(cond) {
			out, err := clause.then.eval(ctx, row, cols)
			if err != nil {
				return nil, err
			}
			return coerceCommon(ctx, out, n.infer(nil))
		}
	}
	if n.els != nil {
		out, err := n.els.eval(ctx, row, cols)
		if err != nil {
			return nil, err
		}
		return coerceCommon(ctx, out, n.infer(nil))
	}
	return nil, nil
}
func (n caseNode) infer(cols map[string]schema.Column) functions.Type {
	var types []functions.Type
	for _, clause := range n.whens {
		types = append(types, clause.then.infer(cols))
	}
	if n.els != nil {
		types = append(types, n.els.infer(cols))
	}
	t, _ := unifyTypeList(types)
	return t
}
func (n caseNode) refs() []string {
	var out []string
	if n.operand != nil {
		out = append(out, n.operand.refs()...)
	}
	for _, clause := range n.whens {
		out = append(out, clause.when.refs()...)
		out = append(out, clause.then.refs()...)
	}
	if n.els != nil {
		out = append(out, n.els.refs()...)
	}
	return out
}

type castNode struct {
	inner  node
	target string
	try    bool
}

func (n castNode) eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error) {
	value, err := n.inner.eval(ctx, row, cols)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	out, err := functions.Cast(ctx, value, n.target)
	if err != nil {
		if n.try {
			return nil, nil
		}
		return nil, err
	}
	return out, nil
}
func (n castNode) infer(map[string]schema.Column) functions.Type {
	return functions.CastReturnType(n.target)
}
func (n castNode) refs() []string { return n.inner.refs() }

type extractNode struct {
	unit  string
	inner node
}

func (n extractNode) eval(ctx functions.Context, row map[string]any, cols map[string]schema.Column) (any, error) {
	value, err := n.inner.eval(ctx, row, cols)
	if err != nil {
		return nil, err
	}
	return functions.Extract(ctx, n.unit, value)
}
func (n extractNode) infer(map[string]schema.Column) functions.Type { return functions.TypeInt }
func (n extractNode) refs() []string                                { return n.inner.refs() }

func asFilterBool(v any) bool {
	return functions.Truthy(v)
}

func schemaType(raw string) functions.Type {
	base := strings.ToLower(raw)
	if i := strings.IndexByte(base, '('); i >= 0 {
		base = base[:i]
	}
	base = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(base), "unsigned"))
	switch strings.TrimSpace(base) {
	case "tinyint", "smallint", "mediumint", "int", "integer":
		return functions.TypeInt
	case "bigint":
		return functions.TypeBigInt
	case "float", "double", "real":
		return functions.TypeDouble
	case "decimal", "numeric":
		return functions.TypeDecimal
	case "date":
		return functions.TypeDate
	case "time":
		return functions.TypeTime
	case "datetime", "timestamp":
		return functions.TypeTimestamp
	case "binary", "varbinary", "blob", "tinyblob", "mediumblob", "longblob":
		return functions.TypeBinary
	case "json":
		return functions.TypeJSON
	default:
		return functions.TypeString
	}
}

func encodeValue(v any) any {
	if b, ok := v.(bool); ok {
		if b {
			return int64(1)
		}
		return int64(0)
	}
	return v
}

func unifyArgTypes(args []node, cols map[string]schema.Column) functions.Type {
	types := make([]functions.Type, len(args))
	for i, arg := range args {
		types[i] = arg.infer(cols)
	}
	t, _ := unifyTypeList(types)
	return t
}

func unifyTypeList(types []functions.Type) (functions.Type, error) {
	var out functions.Type
	for _, t := range types {
		next, err := unifyTypes(out, t)
		if err != nil {
			return functions.TypeUnknown, err
		}
		out = next
	}
	return out, nil
}

func unifyTypes(left, right functions.Type) (functions.Type, error) {
	if left == functions.TypeUnknown {
		return right, nil
	}
	if right == functions.TypeUnknown {
		return left, nil
	}
	if left == right {
		return left, nil
	}
	if isNumericType(left) && isNumericType(right) {
		if left == functions.TypeDouble || right == functions.TypeDouble {
			return functions.TypeDouble, nil
		}
		if left == functions.TypeDecimal || right == functions.TypeDecimal {
			return functions.TypeDecimal, nil
		}
		return functions.TypeBigInt, nil
	}
	if isTemporalType(left) && isTemporalType(right) {
		if left == functions.TypeTimestamp || right == functions.TypeTimestamp {
			return functions.TypeTimestamp, nil
		}
		if left == functions.TypeDate && right == functions.TypeDate {
			return functions.TypeDate, nil
		}
	}
	return functions.TypeUnknown, fmt.Errorf("incompatible types %s and %s", left, right)
}

func isNumericType(t functions.Type) bool {
	switch t {
	case functions.TypeInt, functions.TypeBigInt, functions.TypeDouble, functions.TypeDecimal:
		return true
	default:
		return false
	}
}

func isTemporalType(t functions.Type) bool {
	switch t {
	case functions.TypeDate, functions.TypeTime, functions.TypeTimestamp:
		return true
	default:
		return false
	}
}

func validateExpr(n node) error {
	if n == nil {
		return nil
	}
	if err := checkNodeTypes(n, map[string]schema.Column{}); err != nil {
		return err
	}
	switch typed := n.(type) {
	case litNode, colNode:
		return nil
	case unaryNode:
		return validateExpr(typed.inner)
	case binaryNode:
		if err := validateExpr(typed.left); err != nil {
			return err
		}
		return validateExpr(typed.right)
	case isNullNode:
		return validateExpr(typed.inner)
	case inNode:
		if err := validateExpr(typed.inner); err != nil {
			return err
		}
		for _, item := range typed.list {
			if err := validateExpr(item); err != nil {
				return err
			}
		}
		return nil
	case castNode:
		if functions.CastReturnType(typed.target) == functions.TypeString && !isStringCast(typed.target) {
			return fmt.Errorf("CAST: unsupported type %s", typed.target)
		}
		return validateExpr(typed.inner)
	case extractNode:
		return validateExpr(typed.inner)
	case caseNode:
		if typed.operand != nil {
			if err := validateExpr(typed.operand); err != nil {
				return err
			}
		}
		if len(typed.whens) == 0 {
			return fmt.Errorf("CASE expects at least one WHEN")
		}
		for _, clause := range typed.whens {
			if err := validateExpr(clause.when); err != nil {
				return err
			}
			if err := validateExpr(clause.then); err != nil {
				return err
			}
		}
		return validateExpr(typed.els)
	case callNode:
		return validateCall(typed)
	default:
		return nil
	}
}

func isStringCast(target string) bool {
	base := strings.ToUpper(strings.TrimSpace(target))
	if i := strings.IndexByte(base, '('); i >= 0 {
		base = strings.TrimSpace(base[:i])
	}
	switch base {
	case "STRING", "VARCHAR", "CHAR", "TEXT":
		return true
	default:
		return false
	}
}

func validateCall(n callNode) error {
	name := strings.ToUpper(n.name)
	for _, arg := range n.args {
		if err := validateExpr(arg); err != nil {
			return err
		}
	}
	switch name {
	case "IF":
		if len(n.args) != 3 {
			return fmt.Errorf("IF expects 3 arguments")
		}
		return nil
	case "COALESCE":
		if len(n.args) == 0 {
			return fmt.Errorf("COALESCE expects at least 1 argument")
		}
		return nil
	case "IFNULL", "NULLIF":
		if len(n.args) != 2 {
			return fmt.Errorf("%s expects 2 arguments", name)
		}
		return nil
	}
	fn, ok := functions.Lookup(n.name)
	if !ok {
		return fmt.Errorf("unknown function %s", n.name)
	}
	if len(n.args) < fn.MinArgs || (fn.MaxArgs >= 0 && len(n.args) > fn.MaxArgs) {
		if fn.MinArgs == fn.MaxArgs {
			return fmt.Errorf("%s expects %d argument(s), got %d", fn.Name, fn.MinArgs, len(n.args))
		}
		return fmt.Errorf("%s expects %d..%d argument(s), got %d", fn.Name, fn.MinArgs, fn.MaxArgs, len(n.args))
	}
	return validateStaticArgs(name, n.args)
}

func validateStaticArgs(name string, args []node) error {
	litString := func(i int) (string, bool) {
		if i >= len(args) {
			return "", false
		}
		lit, ok := args[i].(litNode)
		if !ok {
			return "", false
		}
		text, ok := lit.value.(string)
		return text, ok
	}
	litInt := func(i int) (int64, bool) {
		if i >= len(args) {
			return 0, false
		}
		lit, ok := args[i].(litNode)
		if !ok {
			return 0, false
		}
		n, ok := lit.value.(int64)
		return n, ok
	}
	switch name {
	case "TIMESTAMPADD", "TIMESTAMPDIFF":
		if unit, ok := litString(0); ok && !isTimeUnit(unit) {
			return fmt.Errorf("%s: unsupported unit %s", name, unit)
		}
	case "DATE_FORMAT", "DATE_FORMAT_TZ":
		if pattern, ok := litString(1); ok {
			if err := functions.CheckDateFormat(pattern); err != nil {
				return err
			}
		}
	case "SHA2":
		if bits, ok := litInt(1); ok && bits != 0 && bits != 224 && bits != 256 && bits != 384 && bits != 512 {
			return fmt.Errorf("SHA2: unsupported bit length %d", bits)
		}
	case "ROUND":
		if scale, ok := litInt(1); ok && (scale < -30 || scale > 30) {
			return fmt.Errorf("ROUND: scale %d out of range", scale)
		}
	case "REGEXP_LIKE", "REGEXP_REPLACE", "REGEXP_EXTRACT", "REGEXP_EXTRACT_ALL", "REGEXP_COUNT", "REGEXP_INSTR", "REGEXP_SUBSTR":
		if pattern, ok := litString(1); ok {
			if err := functions.CheckRegexp(pattern); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkNodeTypes(n node, cols map[string]schema.Column) error {
	if n == nil {
		return nil
	}
	switch typed := n.(type) {
	case callNode:
		for _, arg := range typed.args {
			if err := checkNodeTypes(arg, cols); err != nil {
				return err
			}
		}
		switch strings.ToUpper(typed.name) {
		case "IF":
			if len(typed.args) == 3 {
				if _, err := unifyTypes(typed.args[1].infer(cols), typed.args[2].infer(cols)); err != nil {
					return fmt.Errorf("IF: %w", err)
				}
			}
		case "COALESCE", "IFNULL":
			types := make([]functions.Type, len(typed.args))
			for i, arg := range typed.args {
				types[i] = arg.infer(cols)
			}
			if _, err := unifyTypeList(types); err != nil {
				return fmt.Errorf("%s: %w", strings.ToUpper(typed.name), err)
			}
		case "GREATEST", "LEAST":
			types := make([]functions.Type, len(typed.args))
			for i, arg := range typed.args {
				types[i] = arg.infer(cols)
			}
			if _, err := unifyTypeList(types); err != nil {
				return fmt.Errorf("%s: %w", strings.ToUpper(typed.name), err)
			}
		}
	case caseNode:
		if typed.operand != nil {
			if err := checkNodeTypes(typed.operand, cols); err != nil {
				return err
			}
		}
		var types []functions.Type
		for _, clause := range typed.whens {
			if err := checkNodeTypes(clause.when, cols); err != nil {
				return err
			}
			if err := checkNodeTypes(clause.then, cols); err != nil {
				return err
			}
			types = append(types, clause.then.infer(cols))
		}
		if typed.els != nil {
			if err := checkNodeTypes(typed.els, cols); err != nil {
				return err
			}
			types = append(types, typed.els.infer(cols))
		}
		if _, err := unifyTypeList(types); err != nil {
			return fmt.Errorf("CASE: %w", err)
		}
	case unaryNode:
		return checkNodeTypes(typed.inner, cols)
	case binaryNode:
		if err := checkNodeTypes(typed.left, cols); err != nil {
			return err
		}
		if err := checkNodeTypes(typed.right, cols); err != nil {
			return err
		}
		if typed.op == "LIKE" {
			return checkLikePattern(typed.right, cols)
		}
		return nil
	case isNullNode:
		return checkNodeTypes(typed.inner, cols)
	case inNode:
		if err := checkNodeTypes(typed.inner, cols); err != nil {
			return err
		}
		for _, item := range typed.list {
			if err := checkNodeTypes(item, cols); err != nil {
				return err
			}
		}
	case castNode:
		return checkNodeTypes(typed.inner, cols)
	case extractNode:
		return checkNodeTypes(typed.inner, cols)
	}
	return nil
}

func checkLikePattern(right node, cols map[string]schema.Column) error {
	if lit, ok := right.(litNode); ok && lit.value == nil {
		return fmt.Errorf("LIKE pattern must be a string")
	}
	typ := right.infer(cols)
	switch typ {
	case functions.TypeString:
		return nil
	case functions.TypeUnknown:
		if len(cols) == 0 {
			return nil
		}
		return fmt.Errorf("LIKE pattern type %s cannot be resolved", likeTypeName(typ))
	default:
		return fmt.Errorf("LIKE pattern must be string, got %s", likeTypeName(typ))
	}
}

func likePattern(v any, typ functions.Type) (string, error) {
	switch typ {
	case functions.TypeString:
		return likeStringValue(v)
	case functions.TypeUnknown:
		return "", fmt.Errorf("LIKE pattern type %s cannot be resolved", likeTypeName(typ))
	default:
		return "", fmt.Errorf("LIKE pattern must be string, got %s", likeTypeName(typ))
	}
}

func likeTypeName(typ functions.Type) string {
	if typ == functions.TypeUnknown {
		return "unknown"
	}
	return string(typ)
}

func likeSubject(v any, typ functions.Type) (string, error) {
	switch typ {
	case functions.TypeString:
		return likeStringValue(v)
	case functions.TypeBinary:
		// Keep the old Filter text conversion for a binary left value.
		// Rejecting TypeBinary on the left would change that compatibility.
		return likeBinaryText(v), nil
	default:
		if raw, ok := v.([]byte); ok {
			return likeBinaryText(raw), nil
		}
		return fmt.Sprint(v), nil
	}
}

func likeStringValue(v any) (string, error) {
	switch typed := v.(type) {
	case string:
		if !utf8.ValidString(typed) {
			return "", fmt.Errorf("LIKE: invalid UTF-8")
		}
		return typed, nil
	case []byte:
		if !utf8.Valid(typed) {
			return "", fmt.Errorf("LIKE: invalid UTF-8")
		}
		return string(typed), nil
	default:
		return "", fmt.Errorf("LIKE: expected string, got %T", v)
	}
}

func likeBinaryText(v any) string {
	if raw, ok := v.([]byte); ok {
		return string(raw)
	}
	return fmt.Sprint(v)
}
