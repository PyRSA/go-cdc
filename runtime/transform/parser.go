package transform

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/PyRSA/go-cdc/runtime/transform/functions"
)

type parser struct {
	s string
	i int
}

func parseExpr(input string) (node, error) {
	p := &parser{s: input}
	expr, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	p.skip()
	if p.i != len(p.s) {
		return nil, fmt.Errorf("unexpected %q", p.s[p.i:])
	}
	return expr, nil
}

func parseFilter(input string) (node, error) {
	return parseExpr(input)
}

func (p *parser) parseOr() (node, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = binaryNode{op: "OR", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (node, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = binaryNode{op: "AND", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (node, error) {
	if p.matchKeyword("NOT") {
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return unaryNode{op: "NOT", inner: inner}, nil
	}
	return p.parseCompare()
}

func (p *parser) parseCompare() (node, error) {
	left, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	p.skip()
	if p.matchKeyword("IS") {
		notNull := p.matchKeyword("NOT")
		if !p.matchKeyword("NULL") {
			return nil, fmt.Errorf("expected NULL")
		}
		return isNullNode{inner: left, not: notNull}, nil
	}
	if p.matchKeyword("IN") {
		p.skip()
		if p.peek() != '(' {
			return nil, fmt.Errorf("expected (")
		}
		p.i++
		var list []node
		for {
			item, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			list = append(list, item)
			p.skip()
			if p.peek() == ',' {
				p.i++
				continue
			}
			if p.peek() == ')' {
				p.i++
				break
			}
			return nil, fmt.Errorf("expected , or )")
		}
		return inNode{inner: left, list: list}, nil
	}
	if p.matchKeyword("LIKE") {
		right, err := p.parseLikeRight()
		if err != nil {
			return nil, err
		}
		return binaryNode{op: "LIKE", left: left, right: right}, nil
	}
	if p.matchKeyword("REGEXP") || p.matchKeyword("RLIKE") {
		right, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		return binaryNode{op: "REGEXP", left: left, right: right}, nil
	}
	if op, ok := p.comparisonOp(); ok {
		right, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		return binaryNode{op: op, left: left, right: right}, nil
	}
	return left, nil
}

func (p *parser) parseAdd() (node, error) {
	left, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for {
		p.skip()
		op := p.peek()
		if op != '+' && op != '-' {
			return left, nil
		}
		p.i++
		right, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		left = binaryNode{op: string(op), left: left, right: right}
	}
}

func (p *parser) parseMul() (node, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for {
		p.skip()
		op := p.peek()
		if op != '*' && op != '/' && op != '%' {
			return left, nil
		}
		p.i++
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = binaryNode{op: string(op), left: left, right: right}
	}
}

func (p *parser) parseUnary() (node, error) {
	p.skip()
	if p.peek() == '-' {
		p.i++
		inner, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return unaryNode{op: "-", inner: inner}, nil
	}
	if p.peek() == '+' {
		p.i++
		return p.parseUnary()
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (node, error) {
	p.skip()
	if p.peek() == '(' {
		p.i++
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		p.skip()
		if p.peek() != ')' {
			return nil, fmt.Errorf("missing )")
		}
		p.i++
		return inner, nil
	}
	if p.matchKeyword("NULL") {
		return litNode{value: nil}, nil
	}
	if p.matchKeyword("TRUE") {
		return litNode{value: true, typ: functions.TypeBoolean}, nil
	}
	if p.matchKeyword("FALSE") {
		return litNode{value: false, typ: functions.TypeBoolean}, nil
	}
	if p.matchKeyword("CASE") {
		return p.parseCase()
	}
	if p.matchKeyword("CAST") {
		return p.parseCast(false)
	}
	if p.matchKeyword("TRY_CAST") {
		return p.parseCast(true)
	}
	if p.matchKeyword("EXTRACT") {
		return p.parseExtract()
	}
	if p.peek() == '\'' {
		text, err := p.string()
		if err != nil {
			return nil, err
		}
		return litNode{value: text, typ: functions.TypeString}, nil
	}
	if unicode.IsDigit(rune(p.peek())) {
		return p.number()
	}
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	p.skip()
	if p.peek() == '(' {
		p.i++
		var args []node
		p.skip()
		if p.peek() != ')' {
			for {
				var arg node
				var err error
				if len(args) == 0 && isTimeUnitFunc(name) {
					arg, err = p.parseTimeUnitOrExpr()
				} else {
					arg, err = p.parseOr()
				}
				if err != nil {
					return nil, err
				}
				args = append(args, arg)
				p.skip()
				if p.peek() == ',' {
					p.i++
					continue
				}
				break
			}
		}
		if p.peek() != ')' {
			return nil, fmt.Errorf("missing )")
		}
		p.i++
		return callNode{name: name, args: args}, nil
	}
	return colNode{name: name}, nil
}

func (p *parser) parseCase() (node, error) {
	out := caseNode{}
	if !p.matchKeyword("WHEN") {
		operand, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		out.operand = operand
		if !p.matchKeyword("WHEN") {
			return nil, fmt.Errorf("expected WHEN")
		}
	}
	for {
		when, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if !p.matchKeyword("THEN") {
			return nil, fmt.Errorf("expected THEN")
		}
		then, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		out.whens = append(out.whens, whenClause{when: when, then: then})
		if !p.matchKeyword("WHEN") {
			break
		}
	}
	if p.matchKeyword("ELSE") {
		els, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		out.els = els
	}
	if !p.matchKeyword("END") {
		return nil, fmt.Errorf("expected END")
	}
	return out, nil
}

func (p *parser) parseCast(try bool) (node, error) {
	p.skip()
	if p.peek() != '(' {
		return nil, fmt.Errorf("expected (")
	}
	p.i++
	inner, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if !p.matchKeyword("AS") {
		return nil, fmt.Errorf("expected AS")
	}
	target, err := p.parseTypeName()
	if err != nil {
		return nil, err
	}
	p.skip()
	if p.peek() != ')' {
		return nil, fmt.Errorf("missing )")
	}
	p.i++
	return castNode{inner: inner, target: target, try: try}, nil
}

func (p *parser) parseExtract() (node, error) {
	p.skip()
	if p.peek() != '(' {
		return nil, fmt.Errorf("expected (")
	}
	p.i++
	unit, err := p.ident()
	if err != nil {
		return nil, err
	}
	if !p.matchKeyword("FROM") {
		return nil, fmt.Errorf("expected FROM")
	}
	inner, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	p.skip()
	if p.peek() != ')' {
		return nil, fmt.Errorf("missing )")
	}
	p.i++
	return extractNode{unit: unit, inner: inner}, nil
}

func (p *parser) parseTypeName() (string, error) {
	name, err := p.ident()
	if err != nil {
		return "", err
	}
	p.skip()
	if p.peek() != '(' {
		return name, nil
	}
	p.i++
	start := p.i
	for p.i < len(p.s) && p.s[p.i] != ')' {
		p.i++
	}
	if p.i >= len(p.s) {
		return "", fmt.Errorf("missing )")
	}
	args := p.s[start:p.i]
	p.i++
	return name + "(" + args + ")", nil
}

func (p *parser) comparisonOp() (string, bool) {
	p.skip()
	ops := []string{"<>", "!=", "<=", ">=", "=", "<", ">"}
	for _, op := range ops {
		if strings.HasPrefix(p.s[p.i:], op) {
			p.i += len(op)
			return op, true
		}
	}
	return "", false
}

// parseLikeRight keeps the old Filter rule that a numeric literal is a string
// pattern, using the original token text so leading zeros and signs survive.
// Numeric columns and expressions still go through parseAdd.
func (p *parser) parseLikeRight() (node, error) {
	p.skip()
	start := p.i
	if text, ok := p.scanLikeNumericLiteral(); ok {
		p.skip()
		switch p.peek() {
		case '+', '-', '*', '/', '%':
			p.i = start
		default:
			return litNode{value: text, typ: functions.TypeString}, nil
		}
	}
	right, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	return rewriteLikePattern(right), nil
}

func (p *parser) scanLikeNumericLiteral() (string, bool) {
	start := p.i
	if p.peek() == '+' || p.peek() == '-' {
		p.i++
	}
	if p.i >= len(p.s) || !unicode.IsDigit(rune(p.s[p.i])) {
		p.i = start
		return "", false
	}
	dots := 0
	for p.i < len(p.s) && (unicode.IsDigit(rune(p.s[p.i])) || p.s[p.i] == '.') {
		if p.s[p.i] == '.' {
			dots++
		}
		p.i++
	}
	text := p.s[start:p.i]
	num := text
	if num[0] == '+' || num[0] == '-' {
		num = num[1:]
	}
	if dots > 1 || num == "" || strings.HasPrefix(num, ".") || strings.HasSuffix(num, ".") {
		p.i = start
		return "", false
	}
	if dots == 0 {
		if _, err := strconv.ParseInt(num, 10, 64); err != nil {
			p.i = start
			return "", false
		}
	}
	return text, true
}

// rewriteLikePattern keeps numeric literals as string patterns when LIKE did
// not consume a bare token, such as a parenthesized number.
func rewriteLikePattern(n node) node {
	if text, ok := likeNumericLiteralText(n); ok {
		return litNode{value: text, typ: functions.TypeString}
	}
	return n
}

func likeNumericLiteralText(n node) (string, bool) {
	switch typed := n.(type) {
	case litNode:
		switch typed.typ {
		case functions.TypeBigInt:
			v, ok := typed.value.(int64)
			if !ok {
				return "", false
			}
			return strconv.FormatInt(v, 10), true
		case functions.TypeDecimal:
			v, ok := typed.value.(string)
			if !ok {
				return "", false
			}
			return v, true
		}
	case unaryNode:
		if typed.op != "-" {
			return "", false
		}
		text, ok := likeNumericLiteralText(typed.inner)
		if !ok {
			return "", false
		}
		return "-" + text, true
	}
	return "", false
}

func (p *parser) number() (node, error) {
	start := p.i
	dots := 0
	for p.i < len(p.s) && (unicode.IsDigit(rune(p.s[p.i])) || p.s[p.i] == '.') {
		if p.s[p.i] == '.' {
			dots++
		}
		p.i++
	}
	text := p.s[start:p.i]
	if dots > 1 || text == "." || strings.HasPrefix(text, ".") || strings.HasSuffix(text, ".") {
		return nil, fmt.Errorf("invalid number %q", text)
	}
	if dots == 1 {
		return litNode{value: text, typ: functions.TypeDecimal}, nil
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("integer literal overflow: %s", text)
	}
	return litNode{value: n, typ: functions.TypeBigInt}, nil
}

func isTimeUnitFunc(name string) bool {
	switch strings.ToUpper(name) {
	case "TIMESTAMPADD", "TIMESTAMPDIFF":
		return true
	default:
		return false
	}
}

func isTimeUnit(name string) bool {
	switch strings.ToUpper(name) {
	case "YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND":
		return true
	default:
		return false
	}
}

func (p *parser) parseTimeUnitOrExpr() (node, error) {
	p.skip()
	if p.peek() == '\'' {
		text, err := p.string()
		if err != nil {
			return nil, err
		}
		return litNode{value: text, typ: functions.TypeString}, nil
	}
	save := p.i
	name, err := p.ident()
	if err == nil && isTimeUnit(name) {
		p.skip()
		if p.peek() == ',' || p.peek() == ')' {
			return litNode{value: strings.ToUpper(name), typ: functions.TypeString}, nil
		}
	}
	p.i = save
	return p.parseOr()
}

func (p *parser) string() (string, error) {
	p.i++
	var b strings.Builder
	for p.i < len(p.s) {
		if p.s[p.i] == '\'' {
			if p.i+1 < len(p.s) && p.s[p.i+1] == '\'' {
				b.WriteByte('\'')
				p.i += 2
				continue
			}
			p.i++
			return b.String(), nil
		}
		b.WriteByte(p.s[p.i])
		p.i++
	}
	return "", fmt.Errorf("unterminated string")
}

func (p *parser) ident() (string, error) {
	p.skip()
	if p.peek() == '`' {
		p.i++
		start := p.i
		for p.i < len(p.s) && p.s[p.i] != '`' {
			p.i++
		}
		if p.i >= len(p.s) {
			return "", fmt.Errorf("unterminated identifier")
		}
		name := p.s[start:p.i]
		p.i++
		return name, nil
	}
	start := p.i
	for p.i < len(p.s) {
		r, size := utf8.DecodeRuneInString(p.s[p.i:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' && r != '$' {
			break
		}
		if start == p.i && unicode.IsDigit(r) {
			break
		}
		p.i += size
	}
	if p.i == start {
		return "", fmt.Errorf("expected identifier")
	}
	return p.s[start:p.i], nil
}

func (p *parser) matchKeyword(word string) bool {
	p.skip()
	if p.i+len(word) > len(p.s) {
		return false
	}
	if !strings.EqualFold(p.s[p.i:p.i+len(word)], word) {
		return false
	}
	end := p.i + len(word)
	if end < len(p.s) {
		r, _ := utf8.DecodeRuneInString(p.s[end:])
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			return false
		}
	}
	p.i = end
	return true
}

func (p *parser) skip() {
	for p.i < len(p.s) && unicode.IsSpace(rune(p.s[p.i])) {
		p.i++
	}
}

func (p *parser) peek() byte {
	if p.i >= len(p.s) {
		return 0
	}
	return p.s[p.i]
}
