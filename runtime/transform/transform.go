// Package transform applies projection, filter, and business keys.
// The first matching rule wins. Projection and filter share one expression engine.
package transform

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PyRSA/go-cdc/common/event"
	"github.com/PyRSA/go-cdc/common/schema"
	"github.com/PyRSA/go-cdc/composer/definition"
	"github.com/PyRSA/go-cdc/runtime/transform/functions"
)

// Rule is one compiled transform entry.
type Rule struct {
	source     *regexp.Regexp
	items      []projItem
	allColumns bool
	filter     node
	keys       []string
}

// Set is the ordered rule list from a pipeline.
type Set struct {
	rules   []Rule
	ctx     functions.Context
	mu      sync.RWMutex
	schemas map[string]map[string]schema.Column
}

// Compile prepares transform rules using UTC for date functions.
func Compile(rules []definition.Transform) (*Set, error) {
	return CompileZone(rules, "UTC")
}

// CompileZone prepares transform rules in the given source.server-time-zone.
func CompileZone(rules []definition.Transform, timeZone string) (*Set, error) {
	loc, err := loadZone(timeZone)
	if err != nil {
		return nil, err
	}
	set := &Set{ctx: functions.Context{Location: loc}}
	for i, rule := range rules {
		re, err := regexp.Compile(rule.SourceTable)
		if err != nil {
			return nil, fmt.Errorf("transform item %d: source-table: %w", i, err)
		}
		compiled := Rule{source: re, keys: splitList(rule.PrimaryKeys)}
		items, all, err := parseProjection(rule.Projection)
		if err != nil {
			return nil, fmt.Errorf("transform item %d: projection: %w", i, err)
		}
		compiled.items = items
		compiled.allColumns = all
		for _, item := range items {
			if err := validateExpr(item.expr); err != nil {
				return nil, fmt.Errorf("transform item %d: projection: %w", i, err)
			}
		}
		if strings.TrimSpace(rule.Filter) != "" {
			filter, err := parseFilter(rule.Filter)
			if err != nil {
				return nil, fmt.Errorf("transform item %d: filter: %w", i, err)
			}
			if err := validateExpr(filter); err != nil {
				return nil, fmt.Errorf("transform item %d: filter: %w", i, err)
			}
			compiled.filter = filter
		}
		set.rules = append(set.rules, compiled)
	}
	return set, nil
}

func loadZone(zone string) (*time.Location, error) {
	zone = strings.TrimSpace(zone)
	if zone == "" || strings.EqualFold(zone, "UTC") || zone == "Z" {
		return time.UTC, nil
	}
	if strings.HasPrefix(zone, "+") || strings.HasPrefix(zone, "-") {
		sign := 1
		raw := zone[1:]
		if strings.HasPrefix(zone, "-") {
			sign = -1
		}
		parts := strings.Split(raw, ":")
		if len(parts) != 2 {
			return nil, fmt.Errorf("source.server-time-zone: %q", zone)
		}
		h, err1 := strconv.Atoi(parts[0])
		m, err2 := strconv.Atoi(parts[1])
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("source.server-time-zone: %q", zone)
		}
		return time.FixedZone(zone, sign*(h*3600+m*60)), nil
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return nil, fmt.Errorf("source.server-time-zone: %q", zone)
	}
	return loc, nil
}

// Validate checks a projection against the columns of one source table.
func (s *Set) Validate(database, table string, columns []string) error {
	if s == nil {
		return nil
	}
	rule, ok := s.match(database, table)
	if !ok {
		return nil
	}
	known := map[string]struct{}{}
	for _, column := range columns {
		known[strings.ToLower(column)] = struct{}{}
	}
	if !rule.allColumns && len(rule.items) > 0 {
		for _, item := range rule.items {
			for _, ref := range item.expr.refs() {
				if _, found := known[strings.ToLower(ref)]; !found {
					return fmt.Errorf("transform.projection: column %s is not on %s.%s", ref, database, table)
				}
			}
		}
	}
	if rule.filter != nil {
		for _, ref := range rule.filter.refs() {
			if _, found := known[strings.ToLower(ref)]; !found {
				return fmt.Errorf("transform.filter: column %s is not on %s.%s", ref, database, table)
			}
		}
	}
	return nil
}

// ValidateSchema checks statically known result types against the source table.
func (s *Set) ValidateSchema(table schema.Table) error {
	if s == nil {
		return nil
	}
	rule, ok := s.match(table.Database, table.Table)
	if !ok {
		return nil
	}
	cols := map[string]schema.Column{}
	for _, column := range table.Columns {
		cols[strings.ToLower(column.Name)] = column
	}
	s.rememberSchema(table.Database, table.Table, cols)
	if !rule.allColumns {
		for _, item := range rule.items {
			if err := checkNodeTypes(item.expr, cols); err != nil {
				return fmt.Errorf("transform.projection: %w", err)
			}
		}
	}
	if rule.filter != nil {
		if err := checkNodeTypes(rule.filter, cols); err != nil {
			return fmt.Errorf("transform.filter: %w", err)
		}
	}
	return nil
}

// ProjectTable keeps the projected columns and the sink business key.
// Callers must invoke ValidateSchema on the same source table first:
// projection type inference depends on the resolved source schema.
// ProjectTable does not itself perform full type validation.
// A primary key that the projection drops is not copied onto the sink table.
// Secondary indexes that reference a dropped column are discarded.
func (s *Set) ProjectTable(table schema.Table) schema.Table {
	out := schema.Table{
		Database:    table.Database,
		Table:       table.Table,
		Comment:     table.Comment,
		Charset:     table.Charset,
		Collation:   table.Collation,
		Columns:     append([]schema.Column(nil), table.Columns...),
		PrimaryKeys: append([]string(nil), table.PrimaryKeys...),
		Indexes:     append([]schema.Index(nil), table.Indexes...),
	}
	for i := range out.Indexes {
		out.Indexes[i].Columns = append([]string(nil), table.Indexes[i].Columns...)
		out.Indexes[i].Prefixes = append([]int(nil), table.Indexes[i].Prefixes...)
	}
	if s == nil {
		return filterIndexes(out)
	}
	rule, ok := s.match(table.Database, table.Table)
	if !ok {
		return filterIndexes(out)
	}
	if len(rule.items) > 0 {
		cols := make([]schema.Column, 0, len(rule.items))
		for _, item := range rule.items {
			cols = append(cols, inferColumn(item, table))
		}
		out.Columns = cols
	}
	if len(rule.keys) > 0 {
		out.PrimaryKeys = append([]string(nil), rule.keys...)
		return filterIndexes(out)
	}
	keep := map[string]struct{}{}
	for _, column := range out.Columns {
		keep[strings.ToLower(column.Name)] = struct{}{}
	}
	keys := make([]string, 0, len(out.PrimaryKeys))
	for _, key := range out.PrimaryKeys {
		if _, found := keep[strings.ToLower(key)]; found {
			keys = append(keys, key)
		}
	}
	out.PrimaryKeys = keys
	return filterIndexes(out)
}

func filterIndexes(table schema.Table) schema.Table {
	keep := map[string]struct{}{}
	for _, column := range table.Columns {
		keep[strings.ToLower(column.Name)] = struct{}{}
	}
	indexes := make([]schema.Index, 0, len(table.Indexes))
	for _, index := range table.Indexes {
		ok := true
		for _, column := range index.Columns {
			if _, found := keep[strings.ToLower(column)]; !found {
				ok = false
				break
			}
		}
		if ok && len(index.Columns) > 0 {
			indexes = append(indexes, index)
		}
	}
	table.Indexes = indexes
	return table
}

// Apply projects and filters one event.
// Filter is evaluated on before/after separately so the sink stays aligned with
// "source ∩ filter":
//   - create: keep only when after matches
//   - delete: keep only when before matches
//   - update stay-in: keep as update
//   - update fall-out (before match, after miss): emit delete of before
//   - update fall-in (before miss, after match): emit create of after
//   - update stay-out: drop
//
// DDL events are returned unchanged. A miss keeps every column.
func (s *Set) Apply(in event.Event) (event.Event, bool, error) {
	if in.Op == event.OpDDL || s == nil {
		return in, true, nil
	}
	rule, ok := s.match(in.SourceDatabase, in.SourceTable)
	if !ok {
		if in.SourceDatabase == "" {
			rule, ok = s.match(in.Database, in.Table)
		}
	}
	if !ok {
		return in, true, nil
	}
	schemaMap := s.schemaCols(in.SourceDatabase, in.SourceTable)
	if schemaMap == nil {
		schemaMap = s.schemaCols(in.Database, in.Table)
	}
	if rule.filter != nil {
		beforeOK, err := s.matchFilter(rule.filter, in.Before, schemaMap)
		if err != nil {
			return event.Event{}, false, err
		}
		afterOK, err := s.matchFilter(rule.filter, in.After, schemaMap)
		if err != nil {
			return event.Event{}, false, err
		}
		switch in.Op {
		case event.OpCreate, event.OpRead:
			if in.After == nil || !afterOK {
				return event.Event{}, false, nil
			}
		case event.OpDelete:
			if in.Before == nil || !beforeOK {
				return event.Event{}, false, nil
			}
		case event.OpUpdate:
			switch {
			case beforeOK && afterOK:
			case beforeOK && !afterOK:
				in.Op = event.OpDelete
				in.After = nil
			case !beforeOK && afterOK:
				in.Op = event.OpCreate
				in.Before = nil
			default:
				return event.Event{}, false, nil
			}
		default:
			ok, err := s.matchFilter(rule.filter, image(in), schemaMap)
			if err != nil {
				return event.Event{}, false, err
			}
			if !ok {
				return event.Event{}, false, nil
			}
		}
	}
	if len(rule.items) > 0 {
		before, err := s.projectRow(in.Before, rule.items, schemaMap)
		if err != nil {
			return event.Event{}, false, err
		}
		after, err := s.projectRow(in.After, rule.items, schemaMap)
		if err != nil {
			return event.Event{}, false, err
		}
		in.Before = before
		in.After = after
		cols := make([]string, len(rule.items))
		for i, item := range rule.items {
			cols[i] = item.alias
		}
		in.Columns = cols
	}
	if len(rule.keys) > 0 {
		in.Keys = append([]string(nil), rule.keys...)
	}
	return in, true, nil
}

func (s *Set) matchFilter(filter node, row map[string]any, cols map[string]schema.Column) (bool, error) {
	if row == nil {
		return false, nil
	}
	value, err := filter.eval(s.ctx, row, cols)
	if err != nil {
		return false, err
	}
	if value == nil {
		return false, nil
	}
	return asFilterBool(value), nil
}

func (s *Set) projectRow(row map[string]any, items []projItem, cols map[string]schema.Column) (map[string]any, error) {
	if row == nil {
		return nil, nil
	}
	out := make(map[string]any, len(items))
	for _, item := range items {
		if item.sourceCol != "" && item.alias == item.sourceCol {
			value, ok := lookup(row, item.sourceCol)
			if ok {
				out[item.alias] = value
			} else {
				out[item.alias] = nil
			}
			continue
		}
		value, err := item.expr.eval(s.ctx, row, cols)
		if err != nil {
			return nil, err
		}
		if cols != nil {
			value, err = functions.Coerce(s.ctx, value, item.expr.infer(cols))
			if err != nil {
				return nil, err
			}
		}
		out[item.alias] = encodeValue(value)
	}
	return out, nil
}

func (s *Set) rememberSchema(database, table string, cols map[string]schema.Column) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.schemas == nil {
		s.schemas = map[string]map[string]schema.Column{}
	}
	s.schemas[strings.ToLower(database+"."+table)] = cols
}

func (s *Set) schemaCols(database, table string) map[string]schema.Column {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.schemas == nil {
		return nil
	}
	return s.schemas[strings.ToLower(database+"."+table)]
}

// ProjectedColumns returns the explicit projection for a source table.
// A nil result means every column is kept.
func (s *Set) ProjectedColumns(database, table string) []string {
	if s == nil {
		return nil
	}
	rule, ok := s.match(database, table)
	if !ok || rule.allColumns || len(rule.items) == 0 {
		return nil
	}
	out := make([]string, len(rule.items))
	for i, item := range rule.items {
		out[i] = item.alias
	}
	return out
}

// ProjectionReferences returns the source columns referenced by an explicit
// projection. Output aliases are omitted. A nil result means every source
// column is kept (`*`, omitted projection, or no matching rule). An empty
// non-nil result means the projection is explicit but references no source column.
func (s *Set) ProjectionReferences(database, table string) []string {
	if s == nil {
		return nil
	}
	rule, ok := s.match(database, table)
	if !ok || rule.allColumns || len(rule.items) == 0 {
		return nil
	}
	var refs []string
	seen := map[string]struct{}{}
	for _, item := range rule.items {
		refs = appendUniqueRefs(refs, seen, item.expr.refs())
	}
	if refs == nil {
		return []string{}
	}
	return refs
}

// FilterReferences returns the source columns referenced by the matching filter.
// A nil result means there is no filter.
func (s *Set) FilterReferences(database, table string) []string {
	if s == nil {
		return nil
	}
	rule, ok := s.match(database, table)
	if !ok || rule.filter == nil {
		return nil
	}
	var refs []string
	seen := map[string]struct{}{}
	refs = appendUniqueRefs(refs, seen, rule.filter.refs())
	if refs == nil {
		return []string{}
	}
	return refs
}

func (s *Set) projectsAllColumns(database, table string) bool {
	if s == nil {
		return true
	}
	rule, ok := s.match(database, table)
	return !ok || rule.allColumns || len(rule.items) == 0
}

// IdentityProjection reports whether every projected output name is the same
// source column. Computed expressions and renamed aliases return false.
func (s *Set) IdentityProjection(database, table string) bool {
	if s.projectsAllColumns(database, table) {
		return true
	}
	rule, _ := s.match(database, table)
	for _, item := range rule.items {
		if item.sourceCol == "" || !strings.EqualFold(item.alias, item.sourceCol) {
			return false
		}
	}
	return true
}

// SourceColumns returns the physical source columns a snapshot must read.
// Computed projection aliases are never included. A nil result means every
// available column is kept. Names are taken from available so the source
// table's original spelling is preserved.
func (s *Set) SourceColumns(database, table string, available []string) []string {
	if s.projectsAllColumns(database, table) {
		return nil
	}
	needed := map[string]struct{}{}
	for _, ref := range s.ProjectionReferences(database, table) {
		needed[strings.ToLower(ref)] = struct{}{}
	}
	for _, ref := range s.FilterReferences(database, table) {
		needed[strings.ToLower(ref)] = struct{}{}
	}
	out := make([]string, 0, len(needed))
	seen := map[string]struct{}{}
	for _, column := range available {
		key := strings.ToLower(column)
		if _, want := needed[key]; !want {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, column)
	}
	return out
}

func appendUniqueRefs(out []string, seen map[string]struct{}, refs []string) []string {
	for _, ref := range refs {
		key := strings.ToLower(ref)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, ref)
	}
	return out
}

func (s *Set) match(database, table string) (Rule, bool) {
	id := database + "." + table
	for _, rule := range s.rules {
		if fullMatch(rule.source, id) {
			return rule, true
		}
	}
	return Rule{}, false
}

func fullMatch(re *regexp.Regexp, value string) bool {
	loc := re.FindStringIndex(value)
	return loc != nil && loc[0] == 0 && loc[1] == len(value)
}

func image(in event.Event) map[string]any {
	if in.Op == event.OpDelete {
		return in.Before
	}
	if in.After != nil {
		return in.After
	}
	return in.Before
}

func splitList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		part = strings.Trim(part, "`")
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
