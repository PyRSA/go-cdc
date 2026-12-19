package transform

import (
	"fmt"
	"strings"

	"github.com/PyRSA/go-cdc/common/schema"
	"github.com/PyRSA/go-cdc/runtime/transform/functions"
)

type projItem struct {
	alias     string
	expr      node
	sourceCol string
}

func parseProjection(raw string) (items []projItem, all bool, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, false, nil
	}
	if raw == "*" {
		return nil, true, nil
	}
	parts, err := splitProjection(raw)
	if err != nil {
		return nil, false, err
	}
	seen := map[string]struct{}{}
	for _, part := range parts {
		item, err := parseProjectionItem(part)
		if err != nil {
			return nil, false, err
		}
		key := strings.ToLower(item.alias)
		if _, exists := seen[key]; exists {
			return nil, false, fmt.Errorf("duplicate projection alias %s", item.alias)
		}
		seen[key] = struct{}{}
		items = append(items, item)
	}
	return items, false, nil
}

func parseProjectionItem(part string) (projItem, error) {
	part = strings.TrimSpace(part)
	p := &parser{s: part}
	expr, err := p.parseOr()
	if err != nil {
		return projItem{}, err
	}
	alias := ""
	if p.matchKeyword("AS") {
		name, err := p.ident()
		if err != nil {
			return projItem{}, err
		}
		alias = name
	}
	p.skip()
	if p.i != len(p.s) {
		return projItem{}, fmt.Errorf("unexpected %q", p.s[p.i:])
	}
	item := projItem{expr: expr, alias: alias}
	if col, ok := expr.(colNode); ok {
		item.sourceCol = col.name
		if item.alias == "" {
			item.alias = col.name
		}
		return item, nil
	}
	if item.alias == "" {
		return projItem{}, fmt.Errorf("computed projection requires AS alias")
	}
	return item, nil
}

func splitProjection(raw string) ([]string, error) {
	var parts []string
	depth := 0
	start := 0
	inString := false
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if inString {
			if ch == '\'' {
				if i+1 < len(raw) && raw[i+1] == '\'' {
					i++
					continue
				}
				inString = false
			}
			continue
		}
		switch ch {
		case '\'':
			inString = true
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 {
				return nil, fmt.Errorf("unbalanced )")
			}
		case ',':
			if depth == 0 {
				part := strings.TrimSpace(raw[start:i])
				if part == "" {
					return nil, fmt.Errorf("empty projection item")
				}
				parts = append(parts, part)
				start = i + 1
			}
		}
	}
	if inString || depth != 0 {
		return nil, fmt.Errorf("unterminated projection")
	}
	part := strings.TrimSpace(raw[start:])
	if part == "" {
		return nil, fmt.Errorf("empty projection item")
	}
	return append(parts, part), nil
}

func inferColumn(item projItem, table schema.Table) schema.Column {
	if item.sourceCol != "" {
		for _, column := range table.Columns {
			if strings.EqualFold(column.Name, item.sourceCol) {
				column.Name = item.alias
				return column
			}
		}
	}
	cols := map[string]schema.Column{}
	for _, column := range table.Columns {
		cols[strings.ToLower(column.Name)] = column
	}
	logical := item.expr.infer(cols)
	if cast, ok := item.expr.(castNode); ok {
		logical = functions.CastReturnType(cast.target)
	}
	return schema.Column{
		Name:     item.alias,
		Type:     functions.SchemaType(logical),
		Nullable: true,
	}
}
