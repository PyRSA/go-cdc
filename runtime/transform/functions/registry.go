package functions

import (
	"fmt"
	"strings"
	"sync"
)

var (
	mu    sync.RWMutex
	funcs = map[string]Func{}
)

// Register adds or replaces a function. Names are case-insensitive.
func Register(fn Func) {
	mu.Lock()
	defer mu.Unlock()
	funcs[strings.ToUpper(fn.Name)] = fn
}

// Lookup returns a registered function.
func Lookup(name string) (Func, bool) {
	mu.RLock()
	defer mu.RUnlock()
	fn, ok := funcs[strings.ToUpper(name)]
	return fn, ok
}

// Call validates arity and evaluates a registered function.
// GREATEST and LEAST require a resolved static type; use GreatestLeast.
func Call(ctx Context, name string, args []any) (any, error) {
	fn, ok := Lookup(name)
	if !ok {
		return nil, fmt.Errorf("unknown function %s", name)
	}
	if len(args) < fn.MinArgs || (fn.MaxArgs >= 0 && len(args) > fn.MaxArgs) {
		if fn.MinArgs == fn.MaxArgs {
			return nil, fmt.Errorf("%s expects %d argument(s), got %d", fn.Name, fn.MinArgs, len(args))
		}
		return nil, fmt.Errorf("%s expects %d..%d argument(s), got %d", fn.Name, fn.MinArgs, fn.MaxArgs, len(args))
	}
	switch strings.ToUpper(fn.Name) {
	case "GREATEST", "LEAST":
		return nil, fmt.Errorf("%s requires a resolved static type; comparison cannot be inferred from runtime arguments", fn.Name)
	}
	return fn.Eval(ctx, args)
}

func init() {
	registerStrings()
	registerHashes()
	registerNumeric()
	registerDateTime()
	registerCast()
	registerRegex()
}
