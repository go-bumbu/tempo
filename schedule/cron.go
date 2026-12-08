package schedule

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/reugn/go-quartz/quartz"
)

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
// such as 7 or 07, or SUN, and whose start is not. Quartz counts Sunday first,
// so such a range is rewritten, with SUN at the end counting as 7: "5-7"
// becomes "6-7,1", "SAT-SUN" becomes "SAT-7,1" and "0-SUN" becomes "1-7". With
// a step it is expanded to day numbers, a named start included: "1-7/2" and
// "MON-7/2" both become "2,4,6,1". Quartz-only tokens — "L" for the last such
// day of the month, "5L", "1#2" for the second occurrence — are passed through
// as-is, so a 5-field expression carrying one keeps Quartz's numbering rather
// than Unix's: "0 3 * * 1#2" fires on the second Sunday, not the second Monday
// a Unix reader would expect. Write the full 6-field Quartz form when using
// those tokens.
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
// and whose start is not. It cannot keep its shape, because Quartz counts
// Sunday as 1, the first day. Without a step it becomes the range up to
// Saturday plus Sunday, and a named start is kept: "5-7" becomes "6-7,1",
// "SAT-SUN" becomes "SAT-7,1", and "0-7" and "0-SUN" become "1-7". With a step
// it is expanded to its days, counting from the Unix start, so a named start
// becomes a number too: "1-7/2" and "MON-7/2" both become "2,4,6,1". When the
// start or step cannot be expanded, the element gets the plain translation and
// go-quartz rejects it. A range with Sunday spelled 7 or SUN at both ends also
// gets the plain translation and stays Sunday only.
func translateDayPart(part string) string {
	base, step, hasStep := strings.Cut(part, "/")
	start, end, isRange := strings.Cut(base, "-")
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
// week: a number that reads as 7, such as 7 or 07, or SUN. A range with Sunday
// spelled this way at both ends, such as "7-7" or "SUN-SUN", is Sunday only.
func isSeventhDay(s string) bool {
	if n, err := strconv.Atoi(s); err == nil {
		return n == 7
	}
	return strings.EqualFold(s, "SUN")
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
// It accepts both the 5-field Unix and 6-field Quartz forms. Call it before
// persisting user input; Scheduler.Create and Scheduler.Update call it too, so
// an invalid expression can never reach the store. Every error it returns
// wraps ErrInvalidCron.
func ValidateCron(expr string) error {
	if strings.TrimSpace(expr) == "" {
		return fmt.Errorf("schedule: %w: an expression is required", ErrInvalidCron)
	}
	if _, err := quartz.NewCronTrigger(NormalizeCron(expr)); err != nil {
		return invalidCron(expr, err)
	}
	return nil
}

// invalidCron wraps ErrInvalidCron and detail, the reason expr is refused,
// keeping both in the chain.
func invalidCron(expr string, detail error) error {
	return fmt.Errorf("schedule: %w %q: %w", ErrInvalidCron, expr, detail)
}
