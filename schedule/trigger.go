package schedule

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/reugn/go-quartz/quartz"
)

// cronTrigger is the trigger the Scheduler registers for a cron: go-quartz's
// CronTrigger, with the fire times it gets wrong caught.
//
// From a time that is not one of the cron's dates, go-quartz rolls a day the
// month lacks into the next month: `0 0 0 31 * ?` from 10 February fires on
// 3 March. cronTrigger checks the date of every fire go-quartz returns and
// searches on when the cron does not name it. go-quartz computes a fire from
// now on every registration and misfire, so the wrong fire would come after
// each of them.
//
// When the month field skips months, go-quartz also skips days of the week the
// cron names at the start of a month: `0 0 9 ? 1/3 MON-FRI` fires on 3 April
// after 31 January, not on the 1st. cronTrigger searches again from the start
// of the month of a fire that may follow such a skip.
//
// go-quartz skips months for d#5, the fifth d of a month, so cronTrigger asks
// it for every d (see fifth). For nW, go-quartz skips a month whose W day is
// the 1st when it enters it from a month the cron does not name, and on a W
// day that is not the nth it skips the rest of the day, so cronTrigger
// computes the W day itself (see nearest). On an LW day that is not the last
// day of the month, go-quartz skips the rest of the day too, so cronTrigger
// takes those fires from the cron with day of month `*` (see everyDay). It
// takes the other days of L, LW and # from go-quartz unchecked.
//
// go-quartz bounds an hour field of `*` or `?` at 59, so after 23:00 it fires
// at 00:00 the next day, a date it has not checked: `0 0 * L * ?` fires on
// 1 October after 23:00 on 30 September. cronTrigger asks it for the hours
// 0-23 instead, the same cron, which it gets right.
//
// go-quartz builds each fire with time.Date, which resolves a wall time that a
// daylight saving change skips or repeats to one instant or the other, a
// different one each side of UTC, so go-quartz fires early or late there, or
// reports expired. cronTrigger asks go-quartz again in a zone with the fixed
// offset of the time the search starts from (see fixedOffsetLimit) when the
// search starts in the second pass of a repeated hour, when go-quartz reports
// expired or returns a fire at or before that time, and when its fire is at or
// after the next change minus the wall time that change skips or repeats: the
// offset before the change, or the one after it for a search that starts in
// the second pass. When go-quartz fires near a later change, however far
// ahead, cronTrigger asks again in the fixed offset in effect before that
// change. In a fixed offset, go-quartz goes on in wall time (see quartzNext): a
// fire in a skipped hour comes the length of the gap later, and only the first
// of several in that hour fires; a repeated hour fires once, in its first
// pass, unless the search starts in its second pass, east and west of UTC. A
// cron does not expire at a change.
//
// go-quartz keeps fire times as int64 Unix nanoseconds, so one after
// 2262-04-11 wraps to a time in the past (see MaxCronYear); cronTrigger
// reports such a cron as expired.
type cronTrigger struct {
	// quartz is go-quartz's CronTrigger for the cron, in loc, with an hour
	// field of `*` or `?` as 0-23, and for d#5, with d in its place (see
	// fifth).
	quartz goQuartzCron
	loc    *time.Location
	// fields holds the values each field of the cron names, second to year,
	// in Quartz numbering (day of the week 1 is Sunday). A d#5 field holds d
	// (see fifth), and an hour field of `*` or `?` holds 0 to 23, as
	// go-quartz is asked for them. A nil set takes every value: `*` and `?`,
	// a year field the cron does not have, and a field using L or W, or #
	// other than d#5. cronTrigger does not check the days of those fields:
	// it takes go-quartz's, except for nW, whose days it computes (see
	// nearest).
	fields [7]valueSet
	// fifth is set for a cron whose day-of-week field is d#5. go-quartz gets
	// d#5 wrong, so quartz is built from the cron with d in its place, and
	// onDate takes only days from the 29th on: the fifth d of a month.
	fifth bool
	// nearest is n for a cron whose day-of-month field is nW, and 0 for any
	// other. go-quartz gets the W day wrong, so NextFireTime computes it
	// (see nextOnWDay) and does not ask quartz.
	nearest int
	// everyDay is set for a cron whose day-of-month field uses W: go-quartz's
	// CronTrigger for the cron quartz is built from, with day of month `*`,
	// which supplies the fires of a W day (see nextOnWDay and laterOnWDay).
	everyDay    goQuartzCron
	description string // go-quartz's description of the cron as written
}

var _ quartz.Trigger = (*cronTrigger)(nil)

// goQuartzCron is a go-quartz CronTrigger and the cron it is built from, which
// quartzNext builds again in a zone with a fixed offset.
type goQuartzCron struct {
	quartz.Trigger
	expr string
}

// newGoQuartzCron builds go-quartz's CronTrigger for expr, whose fire times are
// in loc.
func newGoQuartzCron(expr string, loc *time.Location) (goQuartzCron, error) {
	q, err := quartz.NewCronTriggerWithLoc(expr, loc)
	if err != nil {
		return goQuartzCron{}, err
	}
	return goQuartzCron{Trigger: q, expr: expr}, nil
}

// valueSet is the set of values a cron field names; nil takes every value.
type valueSet map[int]bool

func (s valueSet) has(v int) bool { return s == nil || s[v] }

// cronDescriptors are go-quartz's @-descriptors, as the cron each stands for.
// go-quartz does not export its own copy.
var cronDescriptors = map[string]string{
	"@yearly":  "0 0 0 1 1 *",
	"@monthly": "0 0 0 1 * *",
	"@weekly":  "0 0 0 * * 1",
	"@daily":   "0 0 0 * * *",
	"@hourly":  "0 0 * * * *",
}

// newCronTrigger builds the trigger for expr, a cron in the Quartz form, whose
// fire times are in loc.
func newCronTrigger(expr string, loc *time.Location) (*cronTrigger, error) {
	q, err := newGoQuartzCron(expr, loc)
	if err != nil {
		return nil, err
	}
	t := &cronTrigger{quartz: q, loc: loc, description: q.Description()}
	// go-quartz parsed expr, so it has 6 or 7 fields, split as go-quartz
	// splits them, or is an @-descriptor.
	tokens := strings.Fields(expr)
	if cron, ok := cronDescriptors[strings.Join(tokens, " ")]; ok {
		tokens = strings.Fields(cron)
	}
	// go-quartz is asked for an equivalent cron where it gets the one as
	// written wrong.
	rewritten := false
	if tokens[2] == "*" || tokens[2] == "?" {
		// go-quartz reads an hour field of `?` as `*`, and bounds `*` at 59,
		// not 23: after 23:00 it steps to hour 24, which time.Date turns into
		// 00:00 the next day, without moving the day field on. With 0-23 it
		// does.
		tokens[2] = "0-23"
		rewritten = true
	}
	if day, ok := fifthWeekday(tokens[5]); ok {
		// go-quartz then never runs its code for #, which skips months and,
		// where no month the cron names has a fifth d, recurses until the
		// stack overflows.
		tokens[5] = day
		t.fifth = true
		rewritten = true
	}
	if rewritten {
		if t.quartz, err = newGoQuartzCron(strings.Join(tokens, " "), loc); err != nil {
			return nil, err
		}
	}
	if strings.Contains(tokens[3], "W") {
		daily := slices.Clone(tokens)
		daily[3] = "*"
		if t.everyDay, err = newGoQuartzCron(strings.Join(daily, " "), loc); err != nil {
			return nil, err
		}
		// go-quartz took the field, so it is LW, or nW with n from 1 to 31.
		if n, nErr := strconv.Atoi(strings.TrimSuffix(tokens[3], "W")); nErr == nil {
			t.nearest = n
		}
	}
	for i, token := range tokens {
		c := cronFields[i]
		if token == "*" || token == "?" || strings.ContainsAny(token, c.skip) {
			continue
		}
		// A field out of its range stays unchecked: checkCron refuses it
		// before the Scheduler builds a trigger.
		if values, ok := cronValues(token, c.lo, c.hi, c.names); ok {
			t.fields[i] = make(valueSet, len(values))
			for _, v := range values {
				t.fields[i][v] = true
			}
		}
	}
	return t, nil
}

// NextFireTime returns the first fire after prev, in Unix nanoseconds.
//
// It asks go-quartz (see quartzNext, which searches on in wall time near a
// daylight saving change), and returns its fire when the cron names that date:
// its year, month, day of the month and day of the week, at the wall time
// go-quartz fires. The time of day is go-quartz's. A fire at a wall time that
// daylight saving skips comes the length of the gap later, on whatever date
// that is, and its date is checked at the wall time skipped. A wall time that
// daylight saving repeats fires in its first pass. When the cron names the
// date but go-quartz may have skipped named days of the week before it (see
// mayHaveSkipped), the search goes on from the first instant of the fire's
// month, which fires itself when the cron names it. Where daylight saving
// repeats that midnight, the month starts at its first pass, so a fire there
// does not fire again in the second.
//
// When the cron does not name the date, go-quartz rolled a day the month lacks
// into this month, and skipped what came before in it, such as the 1st of
// `1,31`. So the search goes on from the first instant of that month, which
// fires itself when the cron names it. When that instant is not after the time
// searched from, the search goes on from the first instant of the day after
// the wrong fire, which fires itself when the cron names it: where daylight
// saving skips midnight on the 1st, the first instant time.Date gives for the
// month is in the evening before, from which go-quartz rolls the 31st of `31`
// after 30 September into the 1st again.
//
// Where a daylight saving change that skips wall time comes at the instant the
// search goes on from, a fire at a wall time the change skips comes the length
// of the gap later, and fires before the search goes on (see fireAtStartOf).
// The search goes on from such a change at a midnight the change skips: east
// of UTC, time.Date gives the change for that midnight, and west of it,
// dayAfter does.
//
// It returns quartz.ErrTriggerExpired, as go-quartz does for a cron with no
// fire left, when go-quartz returns a time at or before the one it searched
// from, which is a fire time that wrapped, or one in a year after MaxCronYear,
// past which fire times wrap. Every search starts later than the one before,
// so the year limit ends the search. A daylight saving change does not end it:
// where go-quartz reports expired or goes back near one, quartzNext searches
// on in wall time.
//
// Before all that, for a cron whose day-of-month field is LW, it returns the
// fire after the time searched from on the same day, when that day is the
// cron's LW day and go-quartz missed the fire (see laterOnWDay). For a cron
// whose day-of-month field is nW, it does not ask go-quartz for the date, and
// computes the fire itself (see nextOnWDay).
func (t *cronTrigger) NextFireTime(prev int64) (int64, error) {
	if t.nearest != 0 {
		return t.nextOnWDay(prev)
	}
	from := prev
	for {
		// at is the fire at the wall time go-quartz fires, which for a
		// wall time that a change skips is not the wall time in loc.
		at, err := t.quartzNext(t.quartz, from)
		next := at.UnixNano()
		if later, ok := t.laterOnWDay(from, next, err); ok {
			return later, nil
		}
		if err != nil {
			return 0, err
		}
		if next <= from || at.Year() > MaxCronYear {
			return 0, quartz.ErrTriggerExpired
		}
		// first is the first instant time.Date gives for at's month, in the
		// first pass where daylight saving repeats that midnight: east of
		// UTC, time.Date gives the second pass, and a search from it would
		// fire hour 0 of the 1st again after a fire in the first pass.
		first := time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, t.loc)
		if _, delta, ok := inRepeat(first); ok {
			first = first.Add(-delta)
		}
		// restart is where the search goes on unless fireAtStartOf finds the
		// fire there: first, or the first instant of the day after at (see
		// dayAfter). It is always after from.
		var restart time.Time
		switch {
		case t.onDate(at):
			if !t.mayHaveSkipped(from, first, next) {
				return next, nil
			}
			restart = first
		case first.UnixNano() <= from:
			restart = dayAfter(at.In(t.loc))
		default:
			restart = first
		}
		if fire, ok := t.fireAtStartOf(restart); ok {
			return fire, nil
		}
		from = restart.UnixNano()
	}
}

// fireAtStartOf returns the cron's first fire at or after day, where
// NextFireTime's search goes on, and reports whether it is one a search from
// day would miss: day itself, when the cron names it, or, when a change that
// skips wall time comes at day, a fire on day's date at a wall time the change
// skips, which comes the length of the gap later (see quartzNext). day is such
// a change where the change skips the midnight that starts day's date: east of
// UTC, time.Date gives the change for that midnight, and west of it, dayAfter
// does. In Cairo, which skipped midnight on Friday 2014-08-01,
// `0 30 0 ? * FRI` fires at 01:30 EEST. A fire on a later date is left to the
// search from day, as go-quartz may have skipped named days before it (see
// mayHaveSkipped).
func (t *cronTrigger) fireAtStartOf(day time.Time) (int64, bool) {
	if t.firesAt(day) {
		return day.UnixNano(), true
	}
	before := day.Add(-time.Nanosecond)
	if change, delta, _ := nextChange(before); !change.Equal(day) || delta <= 0 {
		return 0, false
	}
	at, err := t.quartzNext(t.quartz, before.UnixNano())
	if err != nil || !sameDate(at, day) || !t.onDate(at) {
		return 0, false
	}
	return at.UnixNano(), true
}

// quartzNext returns q's first fire after from, or its error, at the wall time
// it fires: in loc, or near a daylight saving change, in a zone with the
// fixed offset of from. go-quartz searches in wall time, from the wall time of
// from, and builds each fire with time.Date, which, west of UTC, puts a wall
// time that a change skips one delta early, the length of the gap, and one
// that a change repeats in its first pass. go-quartz then returns a fire
// before the one it meant, or skips that one as at or before from, firing
// later or reporting expired: in New York, `0 0 2 * * ?` from 01:30 EST on
// 2026-03-08 asks for 02:00, which time.Date makes 01:00 EST, and fires on the
// 9th; `*/5` from 01:00 EST on 2026-11-01 asks for 01:05, which it makes
// 01:05 EDT, and reports expired. East of UTC, time.Date puts a repeated wall
// time in its second pass, so go-quartz skips the first: in Berlin, `*/5`
// from 01:55 CEST on 2026-10-25 fires at 02:00 CET.
//
// In the fixed offset of from, wall time goes on as in Java Quartz and
// java.time. A wall time that a change skips comes the length of the gap
// later, on whatever date that is: `0 0 2` fires at 03:00 EDT, and in Nuuk,
// which skips Saturday 23:00 to Sunday 00:00, a fire on Saturday 23:30 comes
// on Sunday. A cron with several fires in the gap keeps only the first, as the
// search after it goes on from the wall time it moved to. A repeated wall time
// fires once, in its first pass, as the wall clock never goes back: the search
// after the first pass goes on from its end. A search from the second pass
// fires in that pass. The fixed offset gives the right instant for every wall
// time before the next change and for the wall times it skips, before limit
// (see fixedOffsetLimit). A cron with no fire left still expires: NextFireTime
// refuses a fire at or before from.
//
// For a later fire, quartzNext takes go-quartz's in loc, which time.Date gets
// right unless it is near a later change: then quartzNext asks again in the
// fixed offset in effect before that change, from shortly before it (see
// nearChange). In New York, `0 30 2 ? 3 1#2` from 2026-03-08 03:30 EDT asks
// for 02:30 on 2027-03-14, which time.Date makes 01:30 EST; it fires at
// 03:30 EDT.
func (t *cronTrigger) quartzNext(q goQuartzCron, from int64) (time.Time, error) {
	next, err := q.NextFireTime(from)
	at := time.Unix(0, from).In(t.loc)
	if limit, ok := fixedOffsetLimit(at, next, err); ok {
		if fire, ok := fixedOffsetNext(q.expr, at, limit); ok {
			return fire, nil
		}
	}
	fire := time.Unix(0, next).In(t.loc)
	if err != nil || next <= from {
		return fire, err
	}
	if start, ok := nearChange(fire); ok && start.UnixNano() > from {
		_, _, limit := nextChange(start)
		if moved, ok := fixedOffsetNext(q.expr, start, limit); ok {
			return moved, nil
		}
	}
	return fire, nil
}

// nearChange reports whether go-quartz's fire, at, may be in the wrong pass of
// a wall time that a daylight saving change skips or repeats, or delta early
// for one it skips: whether at is within delta, the wall time the change skips
// or repeats, before the change, or after one that repeats it. It returns
// start, the instant before the change minus delta, from which a search in
// start's fixed offset, before its limit (see nextChange), finds the right
// fire. go-quartz searched in wall time and put no fire before at, and
// time.Date gets every wall time before start right, so a search from start
// loses no fire after the time go-quartz searched from.
func nearChange(at time.Time) (time.Time, bool) {
	change, delta, ok := inRepeat(at)
	if !ok {
		change, delta, _ = nextChange(at)
		if delta == 0 || at.Before(change.Add(-delta.Abs())) {
			return time.Time{}, false
		}
	}
	return change.Add(-delta.Abs() - time.Nanosecond), true
}

// fixedOffsetNext returns the first fire of expr after at, in a zone with
// at's fixed offset, and reports whether it is before limit.
func fixedOffsetNext(expr string, at time.Time, limit int64) (time.Time, bool) {
	zone := time.FixedZone(at.Zone())
	fixed, err := quartz.NewCronTriggerWithLoc(expr, zone)
	if err != nil {
		return time.Time{}, false
	}
	next, err := fixed.NextFireTime(at.UnixNano())
	if err != nil || next <= at.UnixNano() || next >= limit {
		return time.Time{}, false
	}
	return time.Unix(0, next).In(zone), true
}

// fixedOffsetLimit reports whether a search from at must run again in at's
// fixed offset, given go-quartz's fire next or its error err in at's location,
// and returns limit, the instant from which a fire found in that offset is
// wrong (see nextChange).
//
// It must when at is in the second pass of a repeated wall time (see
// inRepeat), and when go-quartz reports expired, returns a fire at or before
// at, or returns a fire that is not before the delta before the next change,
// which skips or repeats delta: one that time.Date may have put in the wrong
// pass of the wall time, or that comes after a fire go-quartz skipped there.
// Elsewhere go-quartz's fire is right.
func fixedOffsetLimit(at time.Time, next int64, err error) (int64, bool) {
	end, delta, limit := nextChange(at)
	if _, _, ok := inRepeat(at); ok || err != nil || next <= at.UnixNano() {
		return limit, true
	}
	return limit, delta != 0 && next >= end.Add(-delta.Abs()).UnixNano()
}

// nextChange returns the first daylight saving change after at, in at's
// location, delta, the wall time it skips, or as a negative, the wall time it
// repeats, and limit, the instant from which a fire found in at's fixed offset
// is wrong: the change, or for one that skips wall time, the change plus delta,
// as the wall times it skips come delta later. For a zone with no change after
// at, the change is zero and there is no limit. Past the last change a zone's
// data lists, as after 2037, ZoneBounds also stops near the end of each UTC
// year, where the offset does not change: there delta is 0, which callers take
// as no change, and limit is that bound, so a fire found in at's fixed offset
// after it gives way to go-quartz's, which quartzNext checks as it checks any
// later fire.
func nextChange(at time.Time) (time.Time, time.Duration, int64) {
	_, end := at.ZoneBounds()
	if end.IsZero() {
		return end, 0, math.MaxInt64
	}
	_, before := at.Zone()
	_, after := end.Zone()
	delta := time.Duration(after-before) * time.Second
	return end, delta, end.Add(max(delta, 0)).UnixNano()
}

// inRepeat returns the last daylight saving change at or before at, in at's
// location, and delta, the wall time it repeats, and reports whether it
// repeats wall time and at is within the second pass of it: for a change that
// moves clocks back by delta, at is in [change, change + delta).
func inRepeat(at time.Time) (time.Time, time.Duration, bool) {
	change, _ := at.ZoneBounds()
	if change.IsZero() {
		return change, 0, false
	}
	_, before := change.Add(-time.Nanosecond).Zone()
	_, after := at.Zone()
	delta := time.Duration(before-after) * time.Second
	return change, delta, delta > 0 && at.Before(change.Add(delta))
}

// mayHaveSkipped reports whether go-quartz may have skipped days of the week
// the cron names, before next, a fire on a date the cron names, searched for
// from from, where first is the first instant of next's month. It holds when
// the cron names days of the week and that month started after from: go-quartz
// steps from one named day of the week to the next, and when a step crosses
// the end of a month, it keeps the day of the month it reaches, which is at
// most the 7th, and moves it to the next month the cron names, skipping that
// month's named days before it. `0 30 0 ? 5,9,4 1-6` fires on Friday
// 2024-05-31, then on Monday 2024-09-02, skipping Sunday the 1st. It holds
// for d#5 too, which go-quartz is asked for as d (see fifth). It never holds
// for a day-of-week field of `*`, `?`, dL or d#1 to d#4, which leave fields[5]
// nil: cronTrigger takes those days from go-quartz unchecked, and firesAt
// would take the 1st for them, as for a day-of-month field using L or W.
func (t *cronTrigger) mayHaveSkipped(from int64, first time.Time, next int64) bool {
	return t.fields[5] != nil && from < first.UnixNano() && first.UnixNano() < next
}

// nextOnWDay returns the first fire after from for a cron whose day-of-month
// field is nW: the first fire of the cron with day of month `*` (everyDay, in
// wall time near a daylight saving change, see quartzNext) after from on a W
// day (see nearestWeekday) of a month and year the cron names. go-quartz gets
// the W day wrong: when it enters a month from one the cron does not name and
// the W day of that month is the 1st, it skips the month, and on a W day that
// is not the nth, as Friday the 14th for 15W, it skips the rest of the day. A
// month whose W day the zone skips entirely, as Pacific/Apia skipped
// 2011-12-30, has no fire. It returns quartz.ErrTriggerExpired when no W day
// up to MaxCronYear has a fire after from.
func (t *cronTrigger) nextOnWDay(from int64) (int64, error) {
	at := time.Unix(0, from).In(t.loc)
	// month only counts months, so it is in UTC, which has no daylight saving.
	for month := time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC); month.Year() <= MaxCronYear; month = month.AddDate(0, 1, 0) {
		if !t.fields[6].has(month.Year()) || !t.fields[4].has(int(month.Month())) {
			continue
		}
		day := nearestWeekday(month.Year(), month.Month(), t.nearest)
		wDay := time.Date(month.Year(), month.Month(), day, 12, 0, 0, 0, t.loc)
		if wDay.Day() != day {
			// The zone skipped the W day, and time.Date moved it to another.
			continue
		}
		// The search starts at the instant before the W day, or at from when
		// that is later, and steps over any fire before the W day.
		for start := max(startOfDay(wDay).UnixNano()-1, from); ; {
			at, err := t.quartzNext(t.everyDay, start)
			next := at.UnixNano()
			if err != nil || next <= start {
				break
			}
			if sameDate(at, wDay) {
				return next, nil
			}
			if at.After(wDay) {
				break
			}
			start = next
		}
	}
	return 0, quartz.ErrTriggerExpired
}

// nearestWeekday returns the day of the month that nW names in month of year,
// as Quartz and go-quartz read it: the weekday nearest the nth, or nearest the
// last day when the month has fewer than n days, never in another month. A
// Saturday moves back to the Friday and a Sunday on to the Monday, unless that
// leaves the month: Saturday the 1st moves on to Monday the 3rd, and a Sunday
// that is the last day back to the Friday.
func nearestWeekday(year int, month time.Month, n int) int {
	last := time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC).Day()
	day := min(n, last)
	switch time.Date(year, month, day, 0, 0, 0, 0, time.UTC).Weekday() {
	case time.Saturday:
		if day == 1 {
			return 3
		}
		return day - 1
	case time.Sunday:
		if day == last {
			return day - 2
		}
		return day + 1
	}
	return day
}

// laterOnWDay returns the first fire after from on from's date, for a cron
// whose day-of-month field is LW, when that date is its W day and go-quartz's
// fire after from, next, or its error err, is not on that date. go-quartz
// counts a day as the cron's only when it is the last day of the month, so on
// an LW day that is another, as Friday the 29th when the 31st is a Sunday, it
// moves on to the next month. It finds the W day from the day before, which is
// in the same month, as an LW day is from the 26th on, so the cron's first
// fire after noon that day tells whether from's date is the W day; the cron
// with day of month `*` then gives the fire after from on it. A cron whose
// day-of-month field is nW does not get here (see nextOnWDay).
func (t *cronTrigger) laterOnWDay(from, next int64, err error) (int64, bool) {
	if t.everyDay.Trigger == nil {
		return 0, false
	}
	day := time.Unix(0, from).In(t.loc)
	if err == nil && sameDate(time.Unix(0, next).In(t.loc), day) {
		return 0, false
	}
	noonBefore := time.Date(day.Year(), day.Month(), day.Day()-1, 12, 0, 0, 0, t.loc)
	wDay, err := t.quartz.NextFireTime(noonBefore.UnixNano())
	if err != nil || !sameDate(time.Unix(0, wDay).In(t.loc), day) {
		return 0, false
	}
	later, err := t.quartzNext(t.everyDay, from)
	if err != nil || later.UnixNano() <= from || !sameDate(later, day) {
		return 0, false
	}
	return later.UnixNano(), true
}

// sameDate reports whether a and b, in one location, fall on the same date.
func sameDate(a, b time.Time) bool {
	ay, am, ad := a.Date()
	by, bm, bd := b.Date()
	return ay == by && am == bm && ad == bd
}

// startOfDay returns the first instant of the date of day, in day's location.
// Where daylight saving skips that midnight, the date starts at the change:
// west of UTC, time.Date moves the midnight back onto the date before, and
// east of UTC it gives the change itself. Where daylight saving repeats that
// midnight, the date starts at its first pass: east of UTC, time.Date gives
// the second pass, and the first comes the wall time repeated before it.
func startOfDay(day time.Time) time.Time {
	start := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, day.Location())
	if !sameDate(start, day) {
		_, start = start.ZoneBounds()
	}
	if _, delta, ok := inRepeat(start); ok {
		start = start.Add(-delta)
	}
	return start
}

// dayAfter returns the first instant of the day after the date of at, in at's
// location, which is always after at. When daylight saving skips that
// midnight west of UTC, time.Date moves it back onto the date of at, so the
// day starts at the change instead: the end of the zone in effect before it.
// East of UTC, time.Date gives the change itself.
func dayAfter(at time.Time) time.Time {
	day := time.Date(at.Year(), at.Month(), at.Day()+1, 0, 0, 0, 0, at.Location())
	if day.Day() == at.Day() {
		_, day = day.ZoneBounds()
	}
	return day
}

// onDate reports whether the cron names the date of at: its year, month, day
// of the month and day of the week, which for d#5 is a d from the 29th on.
func (t *cronTrigger) onDate(at time.Time) bool {
	return t.fields[6].has(at.Year()) && t.fields[4].has(int(at.Month())) &&
		t.fields[3].has(at.Day()) && t.fields[5].has(int(at.Weekday())+1) &&
		(!t.fifth || at.Day() >= 29)
}

// firesAt reports whether the cron names at, a time on a whole second: its
// date, hour, minute and second. It holds for a day field using L or W, or #
// other than d#5, which onDate takes on any day: go-quartz needs the other day
// field to be `*` or `?`, so onDate refuses a fire of such a cron only for its
// month or year, which the first instant of that month shares.
func (t *cronTrigger) firesAt(at time.Time) bool {
	return t.onDate(at) && t.fields[2].has(at.Hour()) &&
		t.fields[1].has(at.Minute()) && t.fields[0].has(at.Second())
}

// Description returns go-quartz's description of the cron trigger, with the
// cron as written.
func (t *cronTrigger) Description() string {
	return t.description
}
