package functions

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

func registerDateTime() {
	Register(Func{Name: "YEAR", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("YEAR")})
	Register(Func{Name: "QUARTER", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("QUARTER")})
	Register(Func{Name: "MONTH", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("MONTH")})
	Register(Func{Name: "WEEK", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("WEEK")})
	Register(Func{Name: "DAYOFYEAR", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("DAYOFYEAR")})
	Register(Func{Name: "DAYOFMONTH", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("DAYOFMONTH")})
	Register(Func{Name: "DAYOFWEEK", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("DAYOFWEEK")})
	Register(Func{Name: "HOUR", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("HOUR")})
	Register(Func{Name: "MINUTE", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("MINUTE")})
	Register(Func{Name: "SECOND", MinArgs: 1, MaxArgs: 1, ReturnType: TypeInt, Eval: extractEval("SECOND")})
	Register(Func{Name: "DATE_FORMAT", MinArgs: 2, MaxArgs: 2, ReturnType: TypeString, Eval: evalDateFormat})
	Register(Func{Name: "DATE_FORMAT_TZ", MinArgs: 3, MaxArgs: 3, ReturnType: TypeString, Eval: evalDateFormatTZ})
	Register(Func{Name: "TO_DATE", MinArgs: 1, MaxArgs: 2, ReturnType: TypeDate, Eval: evalToDate})
	Register(Func{Name: "TO_TIMESTAMP", MinArgs: 1, MaxArgs: 2, ReturnType: TypeTimestamp, Eval: evalToTimestamp})
	Register(Func{Name: "TO_TIMESTAMP_LTZ", MinArgs: 1, MaxArgs: 2, ReturnType: TypeTimestamp, Eval: evalToTimestampLTZ})
	Register(Func{Name: "TIMESTAMPADD", MinArgs: 3, MaxArgs: 3, ReturnType: TypeTimestamp, Eval: evalTimestampAdd})
	Register(Func{Name: "TIMESTAMPDIFF", MinArgs: 3, MaxArgs: 3, ReturnType: TypeBigInt, Eval: evalTimestampDiff})
	Register(Func{Name: "DATE_ADD", MinArgs: 2, MaxArgs: 2, ReturnType: TypeTimestamp, Eval: evalDateAdd})
}

// Extract returns one date part. DAYOFWEEK is 1=Sunday .. 7=Saturday.
// WEEK is the ISO-8601 week number.
func Extract(ctx Context, unit string, value any) (any, error) {
	if isNull(value) {
		return nil, nil
	}
	ts, err := parseTime(ctx, value)
	if err != nil {
		return nil, err
	}
	switch strings.ToUpper(unit) {
	case "YEAR":
		return int64(ts.Year()), nil
	case "QUARTER":
		return int64((int(ts.Month())-1)/3 + 1), nil
	case "MONTH":
		return int64(ts.Month()), nil
	case "WEEK":
		_, week := ts.ISOWeek()
		return int64(week), nil
	case "DAYOFYEAR", "DOY":
		return int64(ts.YearDay()), nil
	case "DAYOFMONTH", "DAY":
		return int64(ts.Day()), nil
	case "DAYOFWEEK", "DOW":
		return int64(ts.Weekday()) + 1, nil
	case "HOUR":
		return int64(ts.Hour()), nil
	case "MINUTE":
		return int64(ts.Minute()), nil
	case "SECOND":
		return int64(ts.Second()), nil
	default:
		return nil, errf("EXTRACT", "unsupported unit %s", unit)
	}
}

func extractEval(unit string) func(Context, []any) (any, error) {
	return func(ctx Context, args []any) (any, error) {
		return Extract(ctx, unit, args[0])
	}
}

func parseTime(ctx Context, v any) (time.Time, error) {
	switch typed := v.(type) {
	case time.Time:
		return typed.In(ctx.loc()), nil
	case string:
		return parseTimeString(ctx, typed)
	case []byte:
		return parseTimeString(ctx, string(typed))
	default:
		return time.Time{}, errf("datetime", "expected date/time, got %T", v)
	}
}

func parseTimeString(ctx Context, text string) (time.Time, error) {
	text = strings.TrimSpace(text)
	layouts := []string{
		"2006-01-02 15:04:05.000000",
		"2006-01-02 15:04:05.000",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05Z07:00",
		"2006-01-02",
		"15:04:05.000000",
		"15:04:05",
	}
	for _, layout := range layouts {
		if ts, err := time.ParseInLocation(layout, text, ctx.loc()); err == nil {
			return ts, nil
		}
	}
	return time.Time{}, errf("datetime", "cannot parse %q", text)
}

func formatTime(ts time.Time, kind Type) string {
	switch kind {
	case TypeDate:
		return ts.Format("2006-01-02")
	case TypeTime:
		return ts.Format("15:04:05.000000")
	default:
		return ts.Format("2006-01-02 15:04:05.000000")
	}
}

func evalDateFormat(ctx Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	ts, err := parseTime(ctx, args[0])
	if err != nil {
		return nil, err
	}
	pattern, err := asText("DATE_FORMAT", args[1])
	if err != nil {
		return nil, err
	}
	return formatJava(ts, pattern)
}

func evalDateFormatTZ(ctx Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) || isNull(args[2]) {
		return nil, nil
	}
	ts, err := parseTime(ctx, args[0])
	if err != nil {
		return nil, err
	}
	pattern, err := asText("DATE_FORMAT_TZ", args[1])
	if err != nil {
		return nil, err
	}
	zone, err := asText("DATE_FORMAT_TZ", args[2])
	if err != nil {
		return nil, err
	}
	loc, err := loadFormatZone(zone)
	if err != nil {
		return nil, err
	}
	return formatJava(ts.In(loc), pattern)
}

func evalToDate(ctx Context, args []any) (any, error) {
	if isNull(args[0]) || (len(args) == 2 && isNull(args[1])) {
		return nil, nil
	}
	ts, err := parseWithOptionalFormat(ctx, "TO_DATE", args)
	if err != nil {
		return nil, err
	}
	return formatTime(ts, TypeDate), nil
}

func evalToTimestamp(ctx Context, args []any) (any, error) {
	if isNull(args[0]) || (len(args) == 2 && isNull(args[1])) {
		return nil, nil
	}
	ts, err := parseWithOptionalFormat(ctx, "TO_TIMESTAMP", args)
	if err != nil {
		return nil, err
	}
	return formatTime(ts, TypeTimestamp), nil
}

func evalToTimestampLTZ(ctx Context, args []any) (any, error) {
	if isNull(args[0]) || (len(args) == 2 && isNull(args[1])) {
		return nil, nil
	}
	ts, err := parseWithOptionalFormat(ctx, "TO_TIMESTAMP_LTZ", args)
	if err != nil {
		return nil, err
	}
	// Limited support: the pipeline has no distinct TIMESTAMP_LTZ type.
	// Convert the parsed instant into source.server-time-zone and emit datetime.
	return formatTime(ts.In(ctx.loc()), TypeTimestamp), nil
}

func parseWithOptionalFormat(ctx Context, name string, args []any) (time.Time, error) {
	if len(args) == 1 {
		return parseTime(ctx, args[0])
	}
	text, err := asText(name, args[0])
	if err != nil {
		return time.Time{}, err
	}
	pattern, err := asText(name, args[1])
	if err != nil {
		return time.Time{}, err
	}
	layout, err := javaToGo(pattern)
	if err != nil {
		return time.Time{}, err
	}
	ts, err := time.ParseInLocation(layout, text, ctx.loc())
	if err != nil {
		return time.Time{}, errf(name, "cannot parse %q with format %q", text, pattern)
	}
	return ts, nil
}

func evalTimestampAdd(ctx Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) || isNull(args[2]) {
		return nil, nil
	}
	unit, err := asText("TIMESTAMPADD", args[0])
	if err != nil {
		return nil, err
	}
	n, err := asInt64("TIMESTAMPADD", args[1])
	if err != nil {
		return nil, err
	}
	ts, err := parseTime(ctx, args[2])
	if err != nil {
		return nil, err
	}
	out, err := addUnit(ts, unit, n)
	if err != nil {
		return nil, err
	}
	return formatTime(out, TypeTimestamp), nil
}

func evalDateAdd(ctx Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) {
		return nil, nil
	}
	ts, err := parseTime(ctx, args[0])
	if err != nil {
		return nil, err
	}
	n, err := asInt64("DATE_ADD", args[1])
	if err != nil {
		return nil, err
	}
	out := ts.AddDate(0, 0, int(n))
	// DATE_ADD always returns DATETIME so one expression keeps one logical type.
	return formatTime(out, TypeTimestamp), nil
}

func evalTimestampDiff(ctx Context, args []any) (any, error) {
	if isNull(args[0]) || isNull(args[1]) || isNull(args[2]) {
		return nil, nil
	}
	unit, err := asText("TIMESTAMPDIFF", args[0])
	if err != nil {
		return nil, err
	}
	start, err := parseTime(ctx, args[1])
	if err != nil {
		return nil, err
	}
	end, err := parseTime(ctx, args[2])
	if err != nil {
		return nil, err
	}
	return diffUnit(unit, start, end)
}

func addUnit(ts time.Time, unit string, n int64) (time.Time, error) {
	switch strings.ToUpper(unit) {
	case "YEAR":
		return addMonths(ts, int(n)*12), nil
	case "QUARTER":
		return addMonths(ts, int(n)*3), nil
	case "MONTH":
		return addMonths(ts, int(n)), nil
	case "WEEK":
		return ts.AddDate(0, 0, int(n)*7), nil
	case "DAY":
		return ts.AddDate(0, 0, int(n)), nil
	case "HOUR":
		return ts.Add(time.Duration(n) * time.Hour), nil
	case "MINUTE":
		return ts.Add(time.Duration(n) * time.Minute), nil
	case "SECOND":
		return ts.Add(time.Duration(n) * time.Second), nil
	default:
		return time.Time{}, errf("TIMESTAMPADD", "unsupported unit %s", unit)
	}
}

func addMonths(ts time.Time, months int) time.Time {
	year, month, day := ts.Date()
	total := int(month) - 1 + months
	year += total / 12
	month = time.Month(total%12 + 1)
	if total < 0 && total%12 != 0 {
		year--
		month = time.Month(total%12 + 12 + 1)
		if month > 12 {
			month -= 12
			year++
		}
	}
	last := daysInMonth(year, month)
	if day > last {
		day = last
	}
	return time.Date(year, month, day, ts.Hour(), ts.Minute(), ts.Second(), ts.Nanosecond(), ts.Location())
}

func daysInMonth(year int, month time.Month) int {
	return time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

func diffUnit(unit string, start, end time.Time) (any, error) {
	switch strings.ToUpper(unit) {
	case "YEAR":
		return monthDiff(start, end) / 12, nil
	case "QUARTER":
		return monthDiff(start, end) / 3, nil
	case "MONTH":
		return monthDiff(start, end), nil
	case "WEEK":
		return int64(end.Sub(start).Hours() / 24 / 7), nil
	case "DAY":
		return int64(end.Sub(start).Hours() / 24), nil
	case "HOUR":
		return int64(end.Sub(start).Hours()), nil
	case "MINUTE":
		return int64(end.Sub(start).Minutes()), nil
	case "SECOND":
		return int64(end.Sub(start).Seconds()), nil
	default:
		return nil, errf("TIMESTAMPDIFF", "unsupported unit %s", unit)
	}
}

// monthDiff counts complete calendar months, matching MySQL TIMESTAMPDIFF.
func monthDiff(start, end time.Time) int64 {
	sign := int64(1)
	if end.Before(start) {
		start, end = end, start
		sign = -1
	}
	months := int64((end.Year()-start.Year())*12 + int(end.Month()) - int(start.Month()))
	if end.Day() < start.Day() || (end.Day() == start.Day() && clockLess(end, start)) {
		months--
	}
	return sign * months
}

func clockLess(left, right time.Time) bool {
	if left.Hour() != right.Hour() {
		return left.Hour() < right.Hour()
	}
	if left.Minute() != right.Minute() {
		return left.Minute() < right.Minute()
	}
	if left.Second() != right.Second() {
		return left.Second() < right.Second()
	}
	return left.Nanosecond() < right.Nanosecond()
}

func loadFormatZone(zone string) (*time.Location, error) {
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
			return nil, errf("DATE_FORMAT_TZ", "unknown time zone %q", zone)
		}
		h, err1 := strconv.Atoi(parts[0])
		m, err2 := strconv.Atoi(parts[1])
		if err1 != nil || err2 != nil {
			return nil, errf("DATE_FORMAT_TZ", "unknown time zone %q", zone)
		}
		return time.FixedZone(zone, sign*(h*3600+m*60)), nil
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return nil, errf("DATE_FORMAT_TZ", "unknown time zone %q", zone)
	}
	return loc, nil
}

func formatJava(ts time.Time, pattern string) (string, error) {
	layout, err := javaToGo(pattern)
	if err != nil {
		return "", err
	}
	return ts.Format(layout), nil
}

// CheckDateFormat validates a Java DATE_FORMAT pattern.
func CheckDateFormat(pattern string) error {
	_, err := javaToGo(pattern)
	return err
}

func javaToGo(pattern string) (string, error) {
	replacer := []struct{ java, goLayout string }{
		{"yyyy", "2006"},
		{"SSS", "000"},
		{"yy", "06"},
		{"MM", "01"},
		{"dd", "02"},
		{"HH", "15"},
		{"mm", "04"},
		{"ss", "05"},
		{"M", "1"},
		{"d", "2"},
		{"H", "15"},
		{"m", "4"},
		{"s", "5"},
	}
	var b strings.Builder
	for i := 0; i < len(pattern); {
		if pattern[i] == '\'' {
			i++
			if i < len(pattern) && pattern[i] == '\'' {
				b.WriteByte('\'')
				i++
				continue
			}
			closed := false
			for i < len(pattern) {
				if pattern[i] == '\'' {
					if i+1 < len(pattern) && pattern[i+1] == '\'' {
						b.WriteByte('\'')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				b.WriteByte(pattern[i])
				i++
			}
			if !closed {
				return "", fmt.Errorf("DATE_FORMAT: unterminated quoted literal")
			}
			continue
		}
		matched := false
		for _, item := range replacer {
			if strings.HasPrefix(pattern[i:], item.java) {
				b.WriteString(item.goLayout)
				i += len(item.java)
				matched = true
				break
			}
		}
		if matched {
			continue
		}
		if isASCIILetter(pattern[i]) {
			return "", fmt.Errorf("DATE_FORMAT: unsupported token %q", pattern[i:])
		}
		b.WriteByte(pattern[i])
		i++
	}
	if b.Len() == 0 {
		return "", fmt.Errorf("DATE_FORMAT: empty pattern")
	}
	return b.String(), nil
}

func isASCIILetter(ch byte) bool {
	return ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z'
}
