package schedule

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/reugn/go-quartz/quartz"
)

// MaxCronYear is the last year the year field of a cron may name. go-quartz
// keeps fire times as int64 Unix nanoseconds, which end on 2262-04-11: a later
// fire time wraps around to a wrong one (2263 to 1678, 3940 to 2186), though
// go-quartz parses years up to 3940. 2261 is the last year every fire time of
// which fits; 2262 would fire wrong after April 11. Past 2262-04-11 no cron
// fires correctly, with a year field or without one, so the Scheduler reports
// a cron as expired once its next fire falls after MaxCronYear.
const MaxCronYear = 2261

// NormalizeCron converts a 5-field Unix cron expression
// (minute hour day-of-month month day-of-week) into the 6-field Quartz form
// (second minute hour day-of-month month day-of-week) by prepending a zero
// seconds field and translating the day-of-week field. Unix uses 0=Sunday…6=Saturday
// (7 also Sunday), while Quartz uses 1=Sunday…7=Saturday. Expressions that already
// carry 6 or more fields are returned trimmed but otherwise unchanged.
// go-quartz requires the Quartz form.
//
// The day-of-week translation covers what Unix cron itself can express: plain
// numbers, lists, ranges and steps. Numbers are translated; wildcards and named
// days are left alone, except in a range whose end is a number that reads as 7,
// such as 7 or 07, or SUN, and whose start is neither such a number nor, when
// the end is SUN, SUN too. Quartz counts Sunday first, so such a range is
// rewritten, with SUN at the end counting as 7 and SUN at the start as 0:
// "5-7" becomes "6-7,1", "SAT-SUN" becomes "SAT-7,1", and "0-SUN" and "SUN-7"
// become "1-7". With a step it is expanded to day numbers, a named start
// included: "1-7/2" and "MON-7/2" both become "2,4,6,1", and "SUN-7/2" becomes
// "1,3,5,7". "7-7", "7-SUN" and "SUN-SUN" stay Sunday only, with a step too.
// A range from 7 to another day, such as "7-5" or "7-SAT", wraps around the end
// of the week; it is left as written, and ValidateCron refuses it. A step from
// 7, such as "7/2", is Sunday only and becomes "1".
// Quartz-only tokens — "L" for the last such day of the month, "5L", "1#2" for
// the second occurrence — are passed through as-is, so a 5-field expression
// carrying one keeps Quartz's numbering rather than Unix's: "0 3 * * 1#2"
// fires on the second Sunday, not the second Monday a Unix reader would
// expect. Write the full 6-field Quartz form when using those tokens.
func NormalizeCron(expr string) string {
	expr = strings.TrimSpace(expr)
	fields := strings.Fields(expr)
	if len(fields) == 5 {
		fields[4] = translateDayOfWeek(fields[4])
		return "0 " + strings.Join(fields, " ")
	}
	return expr
}

// translateDayOfWeek converts a Unix day-of-week field (0-7, 0 and 7 are
// Sunday) to Quartz (1-7, 1 is Sunday), one list element at a time, so a step
// applies only to its own element: "1-3/2,5" becomes "2-4/2,6".
func translateDayOfWeek(field string) string {
	parts := strings.Split(field, ",")
	for i, part := range parts {
		parts[i] = translateDayPart(part)
	}
	return strings.Join(parts, ",")
}

// translateDayPart translates one list element: a day or a range, either one
// with an optional step. Numbers are translated; wildcards, names and
// Quartz-only tokens pass through, and so do numbers outside 0-7, which
// go-quartz then rejects.
//
// The exception is a range whose end is spelled 7 or SUN (see isSeventhDay)
// and whose start is neither a number that reads as 7 nor, when the end is
// SUN, SUN too. It cannot keep its shape, because Quartz counts Sunday as 1,
// the first day. SUN at the start of a range whose end is a
// number that reads as 7 (see readsAsSeven) opens the week, as 0 does. Without
// a step it becomes the range up to Saturday plus Sunday, and a named start
// other than SUN is kept: "5-7" becomes "6-7,1", "SAT-SUN" becomes "SAT-7,1",
// and "0-7", "0-SUN" and "SUN-7" become "1-7". With a step it is expanded to
// its days, counting from the Unix start, so a named start becomes a number
// too: "1-7/2" and "MON-7/2" both become "2,4,6,1", and "SUN-7/2" becomes
// "1,3,5,7". When the start or step cannot be expanded, the element gets the
// plain translation and go-quartz rejects it. A range with Sunday spelled 7 at
// both ends, or SUN at both ends, also gets the plain translation and stays
// Sunday only: "7-7", "7-SUN", "7-SUN/2", "SUN-SUN" and "SUN-SUN/2". A range
// from 7 to another day wraps around the end of the week, and is passed
// through as written for ValidateCron to refuse (see wrapsFromSeven): "7-5",
// "7-SAT", "7-5/2". A step from a number that reads as 7, such as "7/2" or
// "07/3", starts on the last day of the week and reaches no other, so it
// becomes Sunday alone, "1", where the plain "1/2" would step on through the
// Quartz week. With a step that is not a positive number it gets the plain
// translation, and go-quartz rejects it.
func translateDayPart(part string) string {
	if wrapsFromSeven(part) {
		return part // refused (see checkUnixDayOfWeek)
	}
	base, step, hasStep := strings.Cut(part, "/")
	start, end, isRange := strings.Cut(base, "-")
	if isRange && readsAsSeven(end) && strings.EqualFold(start, "SUN") {
		start = "0" // SUN opens the week here, as 0 does
	}
	if isRange && isSeventhDay(end) && !isSeventhDay(start) {
		if !hasStep {
			if from := translateDayNumber(start); from != "1" {
				return from + "-7,1"
			}
			return "1-7" // from Sunday 0: every day
		}
		if days, ok := expandToSunday(start, step); ok {
			return days
		}
	}
	if !isRange && hasStep && readsAsSeven(start) {
		if n, err := strconv.Atoi(step); err == nil && n >= 1 {
			return "1" // a step from 7, the last day, reaches no other: Sunday only
		}
	}

	out := translateDayNumber(start)
	if isRange {
		out += "-" + translateDayNumber(end)
	}
	if hasStep {
		out += "/" + step
	}
	return out
}

// isSeventhDay reports whether s spells Sunday as the last day of the Unix
// week: a number that reads as 7 (see readsAsSeven), or SUN. SUN at the start
// of a range whose end reads as 7 is 0 instead (see translateDayPart), so
// "SUN-7" is every day, while "7-7", "7-SUN" and "SUN-SUN" are Sunday only.
func isSeventhDay(s string) bool {
	return readsAsSeven(s) || strings.EqualFold(s, "SUN")
}

// wrapsFromSeven reports whether part, one list element of a Unix day-of-week
// field, is a range, with or without a step, that starts at a number that
// reads as 7 and ends on a day that is not Sunday, such as "7-5" or "7-SAT".
// 7 is Sunday at the end of the Unix week, so such a range wraps around it,
// as "5-2" does, and is refused (see checkUnixDayOfWeek).
func wrapsFromSeven(part string) bool {
	base, _, _ := strings.Cut(part, "/")
	start, end, isRange := strings.Cut(base, "-")
	return isRange && readsAsSeven(start) && !isSeventhDay(end)
}

// readsAsSeven reports whether s is a number that reads as 7, such as 7 or 07.
func readsAsSeven(s string) bool {
	n, err := strconv.Atoi(s)
	return err == nil && n == 7
}

// unixDayNames holds the day names in Unix order, Sunday at 0.
var unixDayNames = []string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}

// expandToSunday lists the Quartz days of the Unix range from start to 7 with
// the given step, in order and without duplicates. It reports false when start
// is not a Unix day or step is not a positive number, and the caller then
// leaves the element for go-quartz to reject.
func expandToSunday(start, step string) (string, bool) {
	from, err := strconv.Atoi(start)
	if err != nil {
		from = slices.Index(unixDayNames, strings.ToUpper(start))
	}
	n, err := strconv.Atoi(step)
	if from < 0 || from > 7 || err != nil || n < 1 {
		return "", false
	}
	var seen [8]bool
	var days []string
	for d := from; d <= 7; d += n {
		q := d%7 + 1
		if !seen[q] {
			seen[q] = true
			days = append(days, strconv.Itoa(q))
		}
	}
	return strings.Join(days, ","), true
}

func translateDayNumber(s string) string {
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > 7 {
		return s
	}
	return strconv.Itoa((n % 7) + 1)
}

// ValidateCron reports whether expr is a cron expression the Scheduler can use.
// It accepts the 5-field Unix form and the Quartz form, 6 fields or 7 with a
// year. Call it before persisting user input; Scheduler.Create and
// Scheduler.Update call it too, so an invalid expression can never reach the
// store. Every error it returns wraps ErrInvalidCron.
func ValidateCron(expr string) error {
	if strings.TrimSpace(expr) == "" {
		return fmt.Errorf("schedule: %w: an expression is required", ErrInvalidCron)
	}
	if _, err := quartzCron(expr); err != nil {
		return invalidCron(expr, err)
	}
	return nil
}

// quartzCron returns expr in the Quartz form NormalizeCron gives it, or why
// expr cannot be used. ValidateCron runs it, and so does the Scheduler before
// it builds a trigger, so a stored cron gets the same checks as the input of
// Create and Update. It checks the day-of-week field of a 5-field cron as
// written first (see checkUnixDayOfWeek), since NormalizeCron leaves an
// element it refuses as written, and one of those is a valid Quartz element
// with another meaning, then the Quartz form (see checkCron). The error is the
// reason alone; the callers wrap it with ErrInvalidCron.
func quartzCron(expr string) (string, error) {
	if fields := strings.Fields(expr); len(fields) == 5 {
		if err := checkUnixDayOfWeek(fields[4]); err != nil {
			return "", err
		}
	}
	normalized := NormalizeCron(expr)
	if err := checkCron(normalized); err != nil {
		return "", err
	}
	return normalized, nil
}

// checkUnixDayOfWeek reports why field, the day-of-week field of a 5-field
// cron, cannot be used, or nil: a range from 7 to a day that is not Sunday
// (see wrapsFromSeven). NormalizeCron leaves such a range as written, and
// go-quartz would read it in Quartz numbering: "7-SAT" as Saturday only.
func checkUnixDayOfWeek(field string) error {
	for part := range strings.SplitSeq(field, ",") {
		if wrapsFromSeven(part) {
			return fmt.Errorf("the day-of-week range %s starts at 7, Sunday at the end of the week, so it wraps: start it at 0", part)
		}
	}
	return nil
}

// invalidCron wraps ErrInvalidCron and detail, the reason expr is refused,
// keeping both in the chain.
func invalidCron(expr string, detail error) error {
	return fmt.Errorf("schedule: %w %q: %w", ErrInvalidCron, expr, detail)
}

// checkCron reports why expr, a cron in the Quartz form NormalizeCron returns,
// cannot be used, or nil (see quartzCron, which runs it). The error is the
// reason alone; the callers wrap it with ErrInvalidCron.
//
// go-quartz parses expr first, so the checks below see a valid Quartz cron of
// 6 or 7 fields, or an @-descriptor such as @daily, which needs no check. They
// catch what go-quartz parses but fires at a wrong time: a value outside its
// field's range in a list, or a year after MaxCronYear (see fieldsInRange),
// and a date that never exists, as 30 February or L-30 in February (see
// datesExist). They also
// catch a d#5 cron whose year field names no month with a fifth d, which
// crashes go-quartz (see fifthWeekdayExists).
func checkCron(expr string) error {
	if err := quartz.ValidateCronExpression(expr); err != nil {
		return err
	}
	// go-quartz splits on ASCII whitespace; a token holding any other space
	// does not parse, so strings.Fields splits a valid cron the same way.
	fields := strings.Fields(expr)
	if len(fields) == 1 {
		return nil // an @-descriptor
	}
	if reason := fieldsInRange(fields); reason != "" {
		return errors.New(reason)
	}
	if reason := datesExist(fields); reason != "" {
		return errors.New(reason)
	}
	if reason := fifthWeekdayExists(fields); reason != "" {
		return errors.New(reason)
	}
	return nil
}

// monthNames are the names a Quartz month field takes, in any case, for 1 to 12.
var monthNames = []string{"JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"}

// weekdayNames are the names a Quartz day-of-week field takes, in any case,
// for 1 (Sunday) to 7.
var weekdayNames = []string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}

// cronFields are the fields of a Quartz cron, in order: the range of numbers
// each takes (names[0] is lo), the characters of a form cronValues does not
// read, which the quartz parser checks against the range itself, and what the
// field must name, for the message that refuses it.
var cronFields = []struct {
	lo, hi int
	names  []string
	skip   string
	want   string
}{
	{lo: 0, hi: 59, want: "the seconds field must name seconds from 0 to 59 only"},
	{lo: 0, hi: 59, want: "the minute field must name minutes from 0 to 59 only"},
	{lo: 0, hi: 23, want: "the hour field must name hours from 0 to 23 only"},
	{lo: 1, hi: 31, skip: "LW", want: "the day-of-month field must name days from 1 to 31 only"},
	{lo: 1, hi: 12, names: monthNames, want: "the month field must name months from 1 to 12 only"},
	// SUN to SAT: a 5-field cron numbers them 0 (or 7) to 6, its Quartz form 1 to 7
	{lo: 1, hi: 7, names: weekdayNames, skip: "L#", want: "the day-of-week field must name days from SUN to SAT only"},
	{lo: 1970, hi: MaxCronYear, want: fmt.Sprintf("the year field must name years from 1970 to %d only", MaxCronYear)},
}

// fieldsInRange checks that every field of fields, a valid Quartz cron of 6 or
// 7 fields, names numbers in its range only, and returns why one does not, or
// "". The quartz parser takes a number out of its range in a list, and fires
// it at another time: month 0 in the December before, month 13 in the January
// after, day 0 on the last day of the month before, minute 60 at minute 0 of
// the next hour, hour 25 at 1:00 of the next day, day of the week 8 on Sunday,
// and day of the week 0 once, on a Saturday, after which the trigger expires.
// The year field takes years up to MaxCronYear anywhere in it, though the
// quartz parser takes them up to 3940: a later one fires at a wrong time. A
// step with no end (`2027/2`, `*/5`) is taken, so only its start counts, and
// `2262/2` is refused: go-quartz fills it up to 3940, as it does `*`, so its
// fire times after 2261 wrap as those of `*` do (see MaxCronYear).
func fieldsInRange(fields []string) string {
	for i, c := range cronFields[:len(fields)] {
		if strings.ContainsAny(fields[i], c.skip) {
			continue
		}
		if _, ok := cronValues(fields[i], c.lo, c.hi, c.names); !ok {
			return c.want
		}
	}
	return ""
}

// datesExist checks that fields, a valid Quartz cron of 6 or 7 fields whose
// numbers are in range (fieldsInRange), names a date that exists, and returns
// why it does not, or "". A day of the month that no month it names has, as
// 30 February or 31 April, never comes, and go-quartz would fire on a day of
// the next month instead. 29 February comes in leap years only: a cron that
// names no other date needs a year field that takes a leap year, one up to
// MaxCronYear (fieldsInRange), past ones included (a year that has passed never
// fires). L-n, n days before the last day of the month, comes only in a month
// of more than n days (see lastDayOffsetExists). Any other day relative to the
// month (L, 15W, LW), every day (`*`) and a day of the week (a day-of-month
// field `?`) come every month.
func datesExist(fields []string) string {
	if n, ok := lastDayOffset(fields[3]); ok {
		return lastDayOffsetExists(fields, n)
	}
	if strings.ContainsAny(fields[3], "LW?*") {
		return ""
	}
	days, ok := cronValues(fields[3], 1, 31, nil)
	if !ok {
		return ""
	}
	months, ok := cronValues(fields[4], 1, 12, monthNames)
	if !ok {
		return ""
	}
	leapDay := false
	for _, m := range months {
		for _, d := range days {
			switch {
			case m == 2 && d == 29:
				leapDay = true
			case d <= daysInMonth[m-1]:
				return ""
			}
		}
	}
	if !leapDay {
		return "never fires: no month it names has a day of the month it names, as with 30 February or 31 April"
	}
	if len(fields) == 7 && !takesLeapYear(fields[6]) {
		return fmt.Sprintf("never fires: it names no date but 29 February, and its year field no leap year up to %d",
			MaxCronYear)
	}
	return ""
}

// lastDayOffset returns n when field, the day-of-month field of a valid Quartz
// cron, is L-n: n days before the last day of the month.
func lastDayOffset(field string) (n int, ok bool) {
	offset, found := strings.CutPrefix(field, "L-")
	if !found {
		return 0, false
	}
	n, err := strconv.Atoi(offset)
	return n, err == nil
}

// lastDayOffsetExists checks that a month the fields of a valid Quartz cron
// name has more than n days, so that its day-of-month field L-n names a day of
// it, and returns why none does, or "". go-quartz counts n days back from the
// last day of every month, and in a month of n days or fewer lands in the
// month before, firing on a wrong day. February has 29 days only when the
// cron takes a leap year: always without a year field, and with one when it
// names a leap year up to MaxCronYear, past ones included, as with 29 February
// (see datesExist).
func lastDayOffsetExists(fields []string, n int) string {
	months, ok := cronValues(fields[4], 1, 12, monthNames)
	if !ok {
		return ""
	}
	leap := len(fields) < 7 || takesLeapYear(fields[6])
	for _, m := range months {
		days := daysInMonth[m-1]
		if m == 2 && leap {
			days = 29
		}
		if days > n {
			return ""
		}
	}
	return fmt.Sprintf("never fires: no month it names has more than %d days, as L-%d needs", n, n)
}

// fifthWeekdayExists checks that fields, a valid Quartz cron of 6 or 7 fields
// whose numbers are in range (fieldsInRange), names a month that has a fifth
// of the day of the week of a d#5 day-of-week field, and returns why it does
// not, or "". Only a year field can name no such month: every month has a
// fifth d in some years, February in some leap years. go-quartz searches the
// months the cron names for a fifth d, cycling through a year field's years
// forever, so it recurses until the stack overflows, which crashes the
// process. As with 29 February (see datesExist), a past year counts.
func fifthWeekdayExists(fields []string) string {
	if len(fields) < 7 {
		return ""
	}
	day, ok := fifthWeekday(fields[5])
	if !ok {
		return ""
	}
	days, okDay := cronValues(day, 1, 7, weekdayNames)
	months, okMonths := cronValues(fields[4], 1, 12, monthNames)
	years, okYears := cronValues(fields[6], 1970, MaxCronYear, nil)
	if !okDay || !okMonths || !okYears {
		return ""
	}
	weekday := time.Weekday(days[0] - 1)
	for _, y := range years {
		for _, m := range months {
			first := time.Date(y, time.Month(m), 1, 0, 0, 0, 0, time.UTC)
			// The first d of the month, then four weeks on.
			fifth := 1 + (int(weekday)-int(first.Weekday())+7)%7 + 28
			if fifth <= first.AddDate(0, 1, -1).Day() {
				return ""
			}
		}
	}
	return fmt.Sprintf("never fires: no month it names has a fifth %s", weekday)
}

// fifthWeekday returns the day of the week of field, a day-of-week field of a
// valid Quartz cron, as written, when field is d#5: the fifth d of a month.
// go-quartz reads the 5 as a number, so d#05 is d#5 too.
func fifthWeekday(field string) (day string, ok bool) {
	day, n, found := strings.Cut(field, "#")
	if !found {
		return "", false
	}
	v, err := strconv.Atoi(n)
	return day, err == nil && v == 5
}

// daysInMonth is the number of days of each month in a year that is not a
// leap year.
var daysInMonth = [12]int{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}

// takesLeapYear reports whether a valid Quartz year field takes a leap year
// up to MaxCronYear.
func takesLeapYear(field string) bool {
	years, ok := cronValues(field, 1970, MaxCronYear, nil)
	if !ok {
		return true
	}
	for _, y := range years {
		if y%4 == 0 && (y%100 != 0 || y%400 == 0) {
			return true
		}
	}
	return false
}

// cronValues returns the numbers a field of a valid Quartz cron names, as the
// quartz parser reads it: `*` and `?` name every one from lo to hi; a list
// names those of its parts; a part is a number or a name (names[0] is lo), a
// range `a-b`, or a step `a/n`, `*/n` or `a-b/n`, of which one with no end
// runs to hi. ok is false on a field that names a number below lo or above hi,
// as either end of a range or step, or that it cannot read. The quartz parser
// refuses a field it cannot read, and a number out of its range alone, as an
// end of a range or as the start of a step, but it takes one in a list, as
// month 0 in `0,1` (see fieldsInRange). Its year range runs to 3940, past the
// hi of a year field, MaxCronYear.
func cronValues(field string, lo, hi int, names []string) (values []int, ok bool) {
	for part := range strings.SplitSeq(field, ",") {
		from, to, step, ok := cronPart(part, lo, hi, names)
		if !ok || from < lo || from > hi || to < lo || to > hi {
			return nil, false
		}
		for v := from; v <= to; v += step {
			values = append(values, v)
		}
	}
	return values, true
}

// cronPart reads one part of a list of a Quartz cron field (see cronValues):
// the numbers from from to to, every step of them.
func cronPart(part string, lo, hi int, names []string) (from, to, step int, ok bool) {
	span, stepText, hasStep := strings.Cut(part, "/")
	step = 1
	if hasStep {
		n, err := strconv.Atoi(stepText)
		if err != nil || n < 1 {
			return 0, 0, 0, false
		}
		step = n
	}
	if span == "*" || span == "?" {
		return lo, hi, step, true
	}
	if first, last, isRange := strings.Cut(span, "-"); isRange {
		from, okFrom := cronNumber(first, lo, names)
		to, okTo := cronNumber(last, lo, names)
		return from, to, step, okFrom && okTo
	}
	from, ok = cronNumber(span, lo, names)
	if !hasStep {
		return from, from, step, ok
	}
	return from, hi, step, ok
}

// cronNumber reads a number, or a name of names, the first of which is lo.
// Like the quartz parser, it reads a number with strconv.Atoi, so a sign is
// taken: +5 is 5.
func cronNumber(s string, lo int, names []string) (int, bool) {
	if n, err := strconv.Atoi(s); err == nil {
		return n, true
	}
	for i, name := range names {
		if strings.EqualFold(s, name) {
			return lo + i, true
		}
	}
	return 0, false
}
