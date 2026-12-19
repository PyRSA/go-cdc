package functions

import (
	"encoding/base64"
	"fmt"
	"math"
	"strings"
	"unicode"
	"unicode/utf8"
)

const maxRepeat = 1 << 20

func registerStrings() {
	Register(Func{Name: "UPPER", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: evalUpper})
	Register(Func{Name: "LOWER", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: evalLower})
	Register(Func{Name: "TRIM", MinArgs: 1, MaxArgs: 2, ReturnType: TypeString, Eval: evalTrim})
	Register(Func{Name: "LTRIM", MinArgs: 1, MaxArgs: 2, ReturnType: TypeString, Eval: evalLTrim})
	Register(Func{Name: "RTRIM", MinArgs: 1, MaxArgs: 2, ReturnType: TypeString, Eval: evalRTrim})
	Register(Func{Name: "BTRIM", MinArgs: 1, MaxArgs: 2, ReturnType: TypeString, Eval: evalTrim})
	Register(Func{Name: "CONCAT", MinArgs: 1, MaxArgs: -1, ReturnType: TypeString, Eval: evalConcat})
	Register(Func{Name: "REPLACE", MinArgs: 3, MaxArgs: 3, ReturnType: TypeString, Eval: evalReplace})
	Register(Func{Name: "REPEAT", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: evalRepeat})
	Register(Func{Name: "STARTSWITH", MinArgs: 2, MaxArgs: 2, ReturnType: TypeBoolean, Eval: evalStartsWith})
	Register(Func{Name: "ENDSWITH", MinArgs: 2, MaxArgs: 2, ReturnType: TypeBoolean, Eval: evalEndsWith})
	Register(Func{Name: "TO_BASE64", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: evalToBase64})
	Register(Func{Name: "FROM_BASE64", MinArgs: 1, MaxArgs: 1, ReturnType: TypeString, Eval: evalFromBase64})
	Register(Func{Name: "FROM_BASE64_BINARY", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBinary, Eval: evalFromBase64Binary})
	Register(Func{Name: "SUBSTR", MinArgs: 2, MaxArgs: 3, ReturnType: TypeString, Eval: evalSubstr})
	Register(Func{Name: "SUBSTRING", MinArgs: 2, MaxArgs: 3, ReturnType: TypeString, Eval: evalSubstr})
	Register(Func{Name: "LEFT", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: evalLeft})
	Register(Func{Name: "RIGHT", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: evalRight})
	Register(Func{Name: "POSITION", MinArgs: 2, MaxArgs: 2, ReturnType: TypeInt, Eval: evalPosition})
	Register(Func{Name: "LOCATE", MinArgs: 2, MaxArgs: 3, ReturnType: TypeInt, Eval: evalLocate})
	Register(Func{Name: "INSTR", MinArgs: 2, MaxArgs: 2, ReturnType: TypeInt, Eval: evalInstr})
	Register(Func{Name: "LPAD", MinArgs: 2, MaxArgs: 3, ReturnType: TypeString, Eval: evalLPad})
	Register(Func{Name: "RPAD", MinArgs: 2, MaxArgs: 3, ReturnType: TypeString, Eval: evalRPad})
	Register(Func{Name: "CONCAT_WS", MinArgs: 2, MaxArgs: -1, ReturnType: TypeString, Eval: evalConcatWS})
	Register(Func{Name: "OVERLAY", MinArgs: 3, MaxArgs: 4, ReturnType: TypeString, Eval: evalOverlay})
	Register(Func{Name: "LENGTH", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalByteLength})
	Register(Func{Name: "BYTE_LENGTH", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalByteLength})
	Register(Func{Name: "OCTET_LENGTH", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalByteLength})
	Register(Func{Name: "CHAR_LENGTH", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalCharLength})
	Register(Func{Name: "CHARACTER_LENGTH", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalCharLength})
	Register(Func{Name: "LEN", MinArgs: 1, MaxArgs: 1, ReturnType: TypeBigInt, Eval: evalCharLength})
}

func evalUpper(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	s, err := asText("UPPER", args[0])
	if err != nil {
		return nil, err
	}
	return strings.ToUpper(s), nil
}

func evalLower(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	s, err := asText("LOWER", args[0])
	if err != nil {
		return nil, err
	}
	return strings.ToLower(s), nil
}

func cutset(name string, args []any) (string, string, error) {
	s, err := asText(name, args[0])
	if err != nil {
		return "", "", err
	}
	if len(args) == 1 || isNull(args[1]) {
		return s, "", nil
	}
	chars, err := asText(name, args[1])
	if err != nil {
		return "", "", err
	}
	return s, chars, nil
}

func evalTrim(_ Context, args []any) (any, error) {
	if isNull(args[0]) || (len(args) == 2 && isNull(args[1]) && args[1] != nil) {
		if isNull(args[0]) {
			return nil, nil
		}
	}
	if isNull(args[0]) {
		return nil, nil
	}
	if len(args) == 2 && isNull(args[1]) {
		return nil, nil
	}
	s, chars, err := cutset("TRIM", args)
	if err != nil {
		return nil, err
	}
	if chars == "" {
		return strings.TrimSpace(s), nil
	}
	return strings.Trim(s, chars), nil
}

func evalLTrim(_ Context, args []any) (any, error) {
	if isNull(args[0]) || (len(args) == 2 && isNull(args[1])) {
		return nil, nil
	}
	s, chars, err := cutset("LTRIM", args)
	if err != nil {
		return nil, err
	}
	if chars == "" {
		return strings.TrimLeftFunc(s, unicode.IsSpace), nil
	}
	return strings.TrimLeft(s, chars), nil
}

func evalRTrim(_ Context, args []any) (any, error) {
	if isNull(args[0]) || (len(args) == 2 && isNull(args[1])) {
		return nil, nil
	}
	s, chars, err := cutset("RTRIM", args)
	if err != nil {
		return nil, err
	}
	if chars == "" {
		return strings.TrimRightFunc(s, unicode.IsSpace), nil
	}
	return strings.TrimRight(s, chars), nil
}

func evalConcat(_ Context, args []any) (any, error) {
	var b strings.Builder
	for _, arg := range args {
		if isNull(arg) {
			return nil, nil
		}
		s, err := asText("CONCAT", arg)
		if err != nil {
			return nil, err
		}
		b.WriteString(s)
	}
	return b.String(), nil
}

func evalReplace(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) || isNull(args[2]) {
		return nil, nil
	}
	s, err := asText("REPLACE", args[0])
	if err != nil {
		return nil, err
	}
	from, err := asText("REPLACE", args[1])
	if err != nil {
		return nil, err
	}
	to, err := asText("REPLACE", args[2])
	if err != nil {
		return nil, err
	}
	return strings.ReplaceAll(s, from, to), nil
}

func evalRepeat(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	s, err := asText("REPEAT", args[0])
	if err != nil {
		return nil, err
	}
	n, err := asInt64("REPEAT", args[1])
	if err != nil {
		return nil, err
	}
	if n <= 0 {
		return "", nil
	}
	if n > maxRepeat || int64(utf8.RuneCountInString(s))*n > maxRepeat {
		return nil, errf("REPEAT", "repeat count %d exceeds limit %d", n, maxRepeat)
	}
	return strings.Repeat(s, int(n)), nil
}

func evalStartsWith(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	s, err := asText("STARTSWITH", args[0])
	if err != nil {
		return nil, err
	}
	p, err := asText("STARTSWITH", args[1])
	if err != nil {
		return nil, err
	}
	return strings.HasPrefix(s, p), nil
}

func evalEndsWith(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	s, err := asText("ENDSWITH", args[0])
	if err != nil {
		return nil, err
	}
	p, err := asText("ENDSWITH", args[1])
	if err != nil {
		return nil, err
	}
	return strings.HasSuffix(s, p), nil
}

func evalToBase64(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	return base64.StdEncoding.EncodeToString(asBytes(args[0])), nil
}

func decodeBase64(name string, v any) ([]byte, error) {
	s, err := asText(name, v)
	if err != nil {
		return nil, err
	}
	out, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, errf(name, "invalid base64")
	}
	return out, nil
}

func evalFromBase64(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	out, err := decodeBase64("FROM_BASE64", args[0])
	if err != nil {
		return nil, err
	}
	if !utf8.Valid(out) {
		return nil, errf("FROM_BASE64", "decoded bytes are not valid UTF-8; use FROM_BASE64_BINARY")
	}
	return string(out), nil
}

func evalFromBase64Binary(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	return decodeBase64("FROM_BASE64_BINARY", args[0])
}

func runeSlice(s string) []rune { return []rune(s) }

func evalSubstr(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) || (len(args) == 3 && isNull(args[2])) {
		return nil, nil
	}
	s, err := asText("SUBSTRING", args[0])
	if err != nil {
		return nil, err
	}
	start, err := asInt64("SUBSTRING", args[1])
	if err != nil {
		return nil, err
	}
	runes := runeSlice(s)
	n := int64(len(runes))
	if start == 0 {
		start = 1
	}
	if start < 0 {
		start = n + start + 1
	}
	length := n
	if len(args) == 3 {
		length, err = asInt64("SUBSTRING", args[2])
		if err != nil {
			return nil, err
		}
		if length < 0 {
			return "", nil
		}
	}
	if start < 1 {
		if start == math.MinInt64 {
			return "", nil
		}
		skip := 1 - start
		if skip >= length {
			return "", nil
		}
		length -= skip
		start = 1
	}
	if start > n || length <= 0 {
		return "", nil
	}
	remain := n - start + 1
	if length > remain {
		length = remain
	}
	from := start - 1
	return string(runes[from : from+length]), nil
}

func evalLeft(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	s, err := asText("LEFT", args[0])
	if err != nil {
		return nil, err
	}
	n, err := asInt64("LEFT", args[1])
	if err != nil {
		return nil, err
	}
	if n <= 0 {
		return "", nil
	}
	runes := runeSlice(s)
	if int(n) >= len(runes) {
		return s, nil
	}
	return string(runes[:n]), nil
}

func evalRight(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	s, err := asText("RIGHT", args[0])
	if err != nil {
		return nil, err
	}
	n, err := asInt64("RIGHT", args[1])
	if err != nil {
		return nil, err
	}
	if n <= 0 {
		return "", nil
	}
	runes := runeSlice(s)
	if int(n) >= len(runes) {
		return s, nil
	}
	return string(runes[len(runes)-int(n):]), nil
}

func indexOfRunes(haystack, needle string, start int) int {
	h := runeSlice(haystack)
	n := runeSlice(needle)
	if start < 1 {
		start = 1
	}
	if len(n) == 0 {
		if start <= len(h)+1 {
			return start
		}
		return 0
	}
	for i := start - 1; i+len(n) <= len(h); i++ {
		match := true
		for j := range n {
			if h[i+j] != n[j] {
				match = false
				break
			}
		}
		if match {
			return i + 1
		}
	}
	return 0
}

func evalPosition(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	needle, err := asText("POSITION", args[0])
	if err != nil {
		return nil, err
	}
	hay, err := asText("POSITION", args[1])
	if err != nil {
		return nil, err
	}
	return int64(indexOfRunes(hay, needle, 1)), nil
}

func evalLocate(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) || (len(args) == 3 && isNull(args[2])) {
		return nil, nil
	}
	needle, err := asText("LOCATE", args[0])
	if err != nil {
		return nil, err
	}
	hay, err := asText("LOCATE", args[1])
	if err != nil {
		return nil, err
	}
	start := int64(1)
	if len(args) == 3 {
		start, err = asInt64("LOCATE", args[2])
		if err != nil {
			return nil, err
		}
	}
	return int64(indexOfRunes(hay, needle, int(start))), nil
}

func evalInstr(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	hay, err := asText("INSTR", args[0])
	if err != nil {
		return nil, err
	}
	needle, err := asText("INSTR", args[1])
	if err != nil {
		return nil, err
	}
	return int64(indexOfRunes(hay, needle, 1)), nil
}

func pad(name string, args []any, left bool) (any, error) {
	if isNull(args[0]) || isNull(args[1]) || (len(args) == 3 && isNull(args[2])) {
		return nil, nil
	}
	s, err := asText(name, args[0])
	if err != nil {
		return nil, err
	}
	n, err := asInt64(name, args[1])
	if err != nil {
		return nil, err
	}
	fill := " "
	if len(args) == 3 {
		fill, err = asText(name, args[2])
		if err != nil {
			return nil, err
		}
	}
	if n < 0 {
		return "", nil
	}
	if n > maxRepeat {
		return nil, errf(name, "pad length %d exceeds limit %d", n, maxRepeat)
	}
	runes := runeSlice(s)
	if int64(len(runes)) >= n {
		return string(runes[:n]), nil
	}
	if fill == "" {
		return s, nil
	}
	need := int(n) - len(runes)
	fillRunes := runeSlice(fill)
	var pad []rune
	for len(pad) < need {
		pad = append(pad, fillRunes...)
	}
	pad = pad[:need]
	if left {
		return string(append(pad, runes...)), nil
	}
	return string(append(runes, pad...)), nil
}

func evalLPad(_ Context, args []any) (any, error) { return pad("LPAD", args, true) }
func evalRPad(_ Context, args []any) (any, error) { return pad("RPAD", args, false) }

func evalConcatWS(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	sep, err := asText("CONCAT_WS", args[0])
	if err != nil {
		return nil, err
	}
	parts := make([]string, 0, len(args)-1)
	for _, arg := range args[1:] {
		if isNull(arg) {
			continue
		}
		s, err := asText("CONCAT_WS", arg)
		if err != nil {
			return nil, err
		}
		parts = append(parts, s)
	}
	return strings.Join(parts, sep), nil
}

func evalOverlay(_ Context, args []any) (any, error) {
	for _, arg := range args {
		if isNull(arg) {
			return nil, nil
		}
	}
	s, err := asText("OVERLAY", args[0])
	if err != nil {
		return nil, err
	}
	repl, err := asText("OVERLAY", args[1])
	if err != nil {
		return nil, err
	}
	start, err := asInt64("OVERLAY", args[2])
	if err != nil {
		return nil, err
	}
	runes := runeSlice(s)
	length := int64(utf8.RuneCountInString(repl))
	if len(args) == 4 {
		length, err = asInt64("OVERLAY", args[3])
		if err != nil {
			return nil, err
		}
	}
	if start < 1 {
		start = 1
	}
	n := int64(len(runes))
	from := n
	if start <= n+1 {
		from = start - 1
	}
	if length < 0 {
		length = 0
	}
	remain := n - from
	if length > remain {
		length = remain
	}
	to := from + length
	out := append([]rune{}, runes[:from]...)
	out = append(out, runeSlice(repl)...)
	out = append(out, runes[to:]...)
	return string(out), nil
}

func evalByteLength(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	switch typed := args[0].(type) {
	case string:
		return int64(len(typed)), nil
	case []byte:
		return int64(len(typed)), nil
	default:
		return int64(len(fmt.Sprint(typed))), nil
	}
}

func evalCharLength(_ Context, args []any) (any, error) {
	if isNull(args[0]) {
		return nil, nil
	}
	s, err := asText("CHAR_LENGTH", args[0])
	if err != nil {
		return nil, err
	}
	return int64(utf8.RuneCountInString(s)), nil
}
