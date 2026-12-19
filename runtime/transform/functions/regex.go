package functions

import (
	"fmt"
	"regexp"
	"regexp/syntax"
	"strings"
	"sync"
	"unicode/utf8"
)

const regexCacheLimit = 128

type regexCache struct {
	mu    sync.Mutex
	order []string
	items map[string]*regexp.Regexp
}

var compiledRegex = &regexCache{items: map[string]*regexp.Regexp{}}

func registerRegex() {
	Register(Func{Name: "REGEXP_LIKE", MinArgs: 2, MaxArgs: 2, ReturnType: TypeBoolean, Eval: evalRegexpLike})
	Register(Func{Name: "REGEXP_REPLACE", MinArgs: 3, MaxArgs: 3, ReturnType: TypeString, Eval: evalRegexpReplace})
	Register(Func{Name: "REGEXP_EXTRACT", MinArgs: 2, MaxArgs: 3, ReturnType: TypeString, Eval: evalRegexpExtract})
	Register(Func{Name: "REGEXP_EXTRACT_ALL", MinArgs: 2, MaxArgs: 3, ReturnType: TypeJSON, Eval: evalRegexpExtractAll})
	Register(Func{Name: "REGEXP_COUNT", MinArgs: 2, MaxArgs: 2, ReturnType: TypeInt, Eval: evalRegexpCount})
	Register(Func{Name: "REGEXP_INSTR", MinArgs: 2, MaxArgs: 2, ReturnType: TypeInt, Eval: evalRegexpInstr})
	Register(Func{Name: "REGEXP_SUBSTR", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: evalRegexpSubstr})
}

func compilePattern(pattern string) (*regexp.Regexp, error) {
	if err := rejectUnsupported(pattern); err != nil {
		return nil, err
	}
	compiledRegex.mu.Lock()
	defer compiledRegex.mu.Unlock()
	if re, ok := compiledRegex.items[pattern]; ok {
		return re, nil
	}
	if _, err := syntax.Parse(pattern, syntax.Perl); err != nil {
		return nil, fmt.Errorf("invalid regular expression: %w", err)
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid regular expression: %w", err)
	}
	if len(compiledRegex.order) >= regexCacheLimit {
		oldest := compiledRegex.order[0]
		compiledRegex.order = compiledRegex.order[1:]
		delete(compiledRegex.items, oldest)
	}
	compiledRegex.items[pattern] = re
	compiledRegex.order = append(compiledRegex.order, pattern)
	return re, nil
}

func rejectUnsupported(pattern string) error {
	inClass := false
	escaped := false
	for i := 0; i < len(pattern); i++ {
		ch := pattern[i]
		if escaped {
			if !inClass && ch >= '1' && ch <= '9' {
				return fmt.Errorf("regular expression backreference is not supported")
			}
			escaped = false
			continue
		}
		if ch == '\\' {
			escaped = true
			continue
		}
		if inClass {
			if ch == ']' {
				inClass = false
			}
			continue
		}
		if ch == '[' {
			inClass = true
			continue
		}
		if strings.HasPrefix(pattern[i:], "(?=") || strings.HasPrefix(pattern[i:], "(?!") ||
			strings.HasPrefix(pattern[i:], "(?<=") || strings.HasPrefix(pattern[i:], "(?<!") {
			return fmt.Errorf("regular expression lookaround is not supported")
		}
	}
	return nil
}

// CheckRegexp validates a pattern at compile time.
func CheckRegexp(pattern string) error {
	_, err := compilePattern(pattern)
	return err
}

func regexpArgs(name string, args []any) (string, string, error) {
	text, err := asText(name, args[0])
	if err != nil {
		return "", "", err
	}
	pattern, err := asText(name, args[1])
	if err != nil {
		return "", "", err
	}
	return text, pattern, nil
}

func evalRegexpLike(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	text, pattern, err := regexpArgs("REGEXP_LIKE", args)
	if err != nil {
		return nil, err
	}
	re, err := compilePattern(pattern)
	if err != nil {
		return nil, err
	}
	return re.MatchString(text), nil
}

func evalRegexpReplace(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) || isNull(args[2]) {
		return nil, nil
	}
	text, pattern, err := regexpArgs("REGEXP_REPLACE", args)
	if err != nil {
		return nil, err
	}
	repl, err := asText("REGEXP_REPLACE", args[2])
	if err != nil {
		return nil, err
	}
	re, err := compilePattern(pattern)
	if err != nil {
		return nil, err
	}
	return re.ReplaceAllString(text, repl), nil
}

func extractIndex(args []any) (int, error) {
	if len(args) < 3 || isNull(args[2]) {
		return 0, nil
	}
	n, err := asInt64("REGEXP_EXTRACT", args[2])
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, errf("REGEXP_EXTRACT", "extractIndex must be >= 0")
	}
	return int(n), nil
}

func evalRegexpExtract(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	text, pattern, err := regexpArgs("REGEXP_EXTRACT", args)
	if err != nil {
		return nil, err
	}
	idx, err := extractIndex(args)
	if err != nil {
		return nil, err
	}
	re, err := compilePattern(pattern)
	if err != nil {
		return nil, err
	}
	match := re.FindStringSubmatch(text)
	if match == nil || idx >= len(match) {
		return nil, nil
	}
	return match[idx], nil
}

func evalRegexpExtractAll(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	text, pattern, err := regexpArgs("REGEXP_EXTRACT_ALL", args)
	if err != nil {
		return nil, err
	}
	idx, err := extractIndex(args)
	if err != nil {
		return nil, err
	}
	re, err := compilePattern(pattern)
	if err != nil {
		return nil, err
	}
	matches := re.FindAllStringSubmatch(text, -1)
	out := make([]string, 0, len(matches))
	for _, match := range matches {
		if idx < len(match) {
			out = append(out, match[idx])
		}
	}
	return out, nil
}

func evalRegexpCount(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	text, pattern, err := regexpArgs("REGEXP_COUNT", args)
	if err != nil {
		return nil, err
	}
	re, err := compilePattern(pattern)
	if err != nil {
		return nil, err
	}
	return int64(len(re.FindAllStringIndex(text, -1))), nil
}

func evalRegexpInstr(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	text, pattern, err := regexpArgs("REGEXP_INSTR", args)
	if err != nil {
		return nil, err
	}
	re, err := compilePattern(pattern)
	if err != nil {
		return nil, err
	}
	loc := re.FindStringIndex(text)
	if loc == nil {
		return int64(0), nil
	}
	return int64(utf8.RuneCountInString(text[:loc[0]]) + 1), nil
}

func evalRegexpSubstr(_ Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	text, pattern, err := regexpArgs("REGEXP_SUBSTR", args)
	if err != nil {
		return nil, err
	}
	re, err := compilePattern(pattern)
	if err != nil {
		return nil, err
	}
	loc := re.FindStringIndex(text)
	if loc == nil {
		return nil, nil
	}
	return text[loc[0]:loc[1]], nil
}

// CacheLen reports the current compiled-pattern cache size for tests.
func CacheLen() int {
	compiledRegex.mu.Lock()
	defer compiledRegex.mu.Unlock()
	return len(compiledRegex.items)
}
