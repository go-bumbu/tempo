package schedule

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	_ "time/tzdata" // the time zones the tests load, wherever they run

	"github.com/reugn/go-quartz/quartz"
)

// builtTrigger returns the trigger New builds for expr, a cron in the Quartz
// form, with loc as Cfg.Location: the one tempo registers with go-quartz.
func builtTrigger(t *testing.T, expr string, loc *time.Location) quartz.Trigger {
	t.Helper()
	s, err := New(Cfg{Store: NewMemStore(), Enqueuer: &fakeEnqueuer{}, Logger: quietLogger(), Location: loc})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	tr, err := s.newTrigger(expr)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return tr
}

// utc returns the instant y-m-d h:min in UTC.
func utc(y int, m time.Month, d, h, min int) time.Time {
	return time.Date(y, m, d, h, min, 0, 0, time.UTC)
}

// fireCase is a cron, the time to compute its fires from, the fires it must
// return in order, and whether it must report expired after them.
type fireCase struct {
	name    string
	cron    string
	from    time.Time
	want    []time.Time
	expired bool
}

// checkFires asks tr for the fires of tc one after the other, each from the
// one before, as go-quartz does.
func checkFires(t *testing.T, tr quartz.Trigger, tc fireCase) {
	t.Helper()
	prev := tc.from.UnixNano()
	for i, want := range tc.want {
		next, err := tr.NextFireTime(prev)
		if err != nil {
			t.Fatalf("fire %d: expected %v, got error %v", i+1, want, err)
		}
		if got := time.Unix(0, next).In(want.Location()); !got.Equal(want) {
			t.Fatalf("fire %d: expected %v, got %v", i+1, want, got)
		}
		prev = next
	}
	if !tc.expired {
		return
	}
	next, err := tr.NextFireTime(prev)
	if !errors.Is(err, quartz.ErrTriggerExpired) {
		t.Errorf("expected quartz.ErrTriggerExpired after %d fires, got %v, %v", len(tc.want), time.Unix(0, next).UTC(), err)
	}
}

// TestTriggerReportsExpiredInsteadOfGoingBackInTime pins that the trigger New
// builds never returns a fire at or before the time it computes from, nor one
// after MaxCronYear: go-quartz wraps a fire time past 2262-04-11 to one in the
// past, and loops there.
func TestTriggerReportsExpiredInsteadOfGoingBackInTime(t *testing.T) {
	tests := []fireCase{
		{
			// go-quartz returns 1742-06-12 after 2027-01-01, then 2027-01-01 again.
			name:    "open year step past 2261",
			cron:    "0 0 0 1 1 ? 2027/300",
			from:    utc(2026, 12, 7, 0, 0),
			want:    []time.Time{utc(2027, 1, 1, 0, 0)},
			expired: true,
		},
		{
			// go-quartz returns 1678-06-12, again and again. Stored rows can
			// hold it, as they bypass ValidateCron.
			name:    "year after 2261",
			cron:    "0 0 0 1 1 ? 2263",
			from:    utc(2026, 12, 7, 0, 0),
			expired: true,
		},
		{
			// go-quartz returns 2262-01-01, which fits in int64 nanoseconds,
			// but the fire after it would not.
			name:    "next fire after MaxCronYear",
			cron:    "0 0 0 1 1 ?",
			from:    utc(2261, 6, 1, 0, 0),
			expired: true,
		},
		{
			name: "a year to come still fires",
			cron: "0 0 0 1 1 ? 2027",
			from: utc(2026, 12, 7, 0, 0),
			want: []time.Time{utc(2027, 1, 1, 0, 0)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, time.UTC), tc)
		})
	}
}

// TestTriggerFiresOnTheCronsDates pins that the trigger New builds fires on
// the cron's own dates. From a time that is not one of them, go-quartz rolls
// a day the month lacks into the next month: its first fire is wrong.
func TestTriggerFiresOnTheCronsDates(t *testing.T) {
	tests := []fireCase{
		{
			// go-quartz: 2027-03-01, which is not 29 February.
			name: "29 February",
			cron: "0 0 0 29 2 ?",
			from: utc(2026, 12, 7, 0, 0),
			want: []time.Time{utc(2028, 2, 29, 0, 0), utc(2032, 2, 29, 0, 0)},
		},
		{
			// go-quartz: 2027-03-03.
			name: "31st from February",
			cron: "0 0 0 31 * ?",
			from: utc(2027, 2, 10, 0, 0),
			want: []time.Time{utc(2027, 3, 31, 0, 0), utc(2027, 5, 31, 0, 0)},
		},
		{
			// go-quartz: 2028-03-02.
			name: "31st from February in a leap year",
			cron: "0 0 0 31 * ?",
			from: utc(2028, 2, 10, 0, 0),
			want: []time.Time{utc(2028, 3, 31, 0, 0), utc(2028, 5, 31, 0, 0)},
		},
		{
			// Already right in go-quartz: it starts on one of the cron's dates.
			name: "31st from a 31st",
			cron: "0 0 0 31 * ?",
			from: utc(2027, 1, 31, 0, 0),
			want: []time.Time{utc(2027, 3, 31, 0, 0), utc(2027, 5, 31, 0, 0)},
		},
		{
			// go-quartz: 2027-07-01.
			name: "31st from later on a 31st",
			cron: "0 0 0 31 * ?",
			from: utc(2027, 5, 31, 12, 0),
			want: []time.Time{utc(2027, 7, 31, 0, 0)},
		},
		{
			// go-quartz: 2027-05-01.
			name: "31st of April or May",
			cron: "0 0 0 31 4,5 ?",
			from: utc(2026, 12, 7, 12, 0),
			want: []time.Time{utc(2027, 5, 31, 0, 0)},
		},
		{
			// go-quartz: 2027-03-03. Searching on from there would skip 1 March.
			name: "1st or 31st",
			cron: "0 0 0 1,31 * ?",
			from: utc(2027, 2, 10, 0, 0),
			want: []time.Time{utc(2027, 3, 1, 0, 0), utc(2027, 3, 31, 0, 0)},
		},
		{
			name: "1st or 31st at noon",
			cron: "0 0 12 1,31 * ?",
			from: utc(2027, 2, 10, 0, 0),
			want: []time.Time{utc(2027, 3, 1, 12, 0), utc(2027, 3, 31, 12, 0)},
		},
		{
			name: "2nd or 31st",
			cron: "0 0 0 2,31 * ?",
			from: utc(2027, 2, 10, 0, 0),
			want: []time.Time{utc(2027, 3, 2, 0, 0), utc(2027, 3, 31, 0, 0)},
		},
		{
			// 2100 is not a leap year.
			name: "29 February across 2100",
			cron: "0 0 0 29 2 ?",
			from: utc(2096, 3, 1, 0, 0),
			want: []time.Time{utc(2104, 2, 29, 0, 0)},
		},
		{
			name: "31st of months that mostly lack it",
			cron: "0 0 0 31 2,4,6,9,11,12 ?",
			from: utc(2027, 1, 1, 0, 0),
			want: []time.Time{utc(2027, 12, 31, 0, 0)},
		},
		{
			// Each year before 2116 is a wrong fire to search past.
			name:    "29 February in a run of years with one leap year",
			cron:    "0 0 0 29 2 ? 2101,2102,2103,2105,2106,2107,2109,2110,2111,2113,2114,2115,2116",
			from:    utc(2026, 12, 7, 0, 0),
			want:    []time.Time{utc(2116, 2, 29, 0, 0)},
			expired: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, time.UTC), tc)
		})
	}
}

// TestTriggerFiresOnTheWeekdaysAtAMonthsStart pins that the trigger New builds
// fires on the days of the week a cron names at the start of a month. When the
// month field skips months, go-quartz keeps the day of the month that the week
// days would reach in the next month, and fires on it in the month the cron
// names next, skipping the named days before it.
func TestTriggerFiresOnTheWeekdaysAtAMonthsStart(t *testing.T) {
	tests := []fireCase{
		{
			// go-quartz: 2024-09-02, skipping Sunday 1 September.
			name: "Sunday to Friday in April, May and September",
			cron: "0 30 0 ? 5,9,4 1-6",
			from: utc(2024, 5, 31, 0, 30),
			want: []time.Time{utc(2024, 9, 1, 0, 30), utc(2024, 9, 2, 0, 30)},
		},
		{
			// go-quartz: 2025-04-03, skipping Tuesday 1 and Wednesday 2 April.
			name: "weekdays every third month",
			cron: "0 0 9 ? 1/3 MON-FRI",
			from: utc(2025, 1, 31, 9, 0),
			want: []time.Time{utc(2025, 4, 1, 9, 0), utc(2025, 4, 2, 9, 0)},
		},
		{
			// go-quartz: 2025-02-02, skipping Saturday 1 February.
			name: "weekends in February",
			cron: "0 0 9 ? 2 SAT,SUN",
			from: utc(2024, 2, 25, 9, 0),
			want: []time.Time{utc(2025, 2, 1, 9, 0), utc(2025, 2, 2, 9, 0)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, time.UTC), tc)
		})
	}
}

// TestTriggerFiresOnTheFifthWeekday pins that the trigger New builds fires a
// d#5 cron on every fifth d. When a month has no fifth d, go-quartz moves to
// the next month but keeps the day of the month it reached, and when the month
// field wraps it searches the year it left, then adds the year on top.
func TestTriggerFiresOnTheFifthWeekday(t *testing.T) {
	tests := []fireCase{
		{
			// go-quartz: 2027-01-31, skipping 2026-11-29.
			name: "fifth Sunday",
			cron: "0 0 12 ? * 1#5",
			from: utc(2026, 9, 30, 23, 0),
			want: []time.Time{utc(2026, 11, 29, 12, 0), utc(2027, 1, 31, 12, 0), utc(2027, 5, 30, 12, 0)},
		},
		{
			// go-quartz: 2028-02-29, skipping 2027-11-30.
			name: "fifth Tuesday of February or November",
			cron: "0 0 0 ? 2,11 3#5 2026-2040",
			from: utc(2026, 12, 1, 0, 0),
			want: []time.Time{utc(2027, 11, 30, 0, 0), utc(2028, 2, 29, 0, 0), utc(2032, 11, 30, 0, 0)},
		},
		{
			name:    "fifth Sunday in one year",
			cron:    "0 0 12 ? * 1#5 2026",
			from:    utc(2026, 9, 30, 23, 0),
			want:    []time.Time{utc(2026, 11, 29, 12, 0)},
			expired: true,
		},
		{
			name: "fifth Saturday, named in lower case, with a 05",
			cron: "0 0 12 ? * sat#05",
			from: utc(2026, 9, 30, 23, 0),
			want: []time.Time{utc(2026, 10, 31, 12, 0), utc(2027, 1, 30, 12, 0)},
		},
		{
			// checkCron refuses it; go-quartz alone recurses until the stack
			// overflows.
			name:    "no month with a fifth Saturday",
			cron:    "0 0 1 ? 2 7#5 2025,2036,2037",
			from:    utc(2026, 9, 30, 23, 0),
			expired: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, time.UTC), tc)
		})
	}
}

// TestTriggerFiresLaterOnTheWeekdayOfAWDay pins that the trigger New builds
// keeps the fires of a W day of the month after a time on that day. go-quartz
// skips the rest of the day to the next month, for nW unless the weekday is
// the nth, and for LW on any day.
func TestTriggerFiresLaterOnTheWeekdayOfAWDay(t *testing.T) {
	tests := []fireCase{
		{
			// Saturday the 15th: Friday the 14th. go-quartz: 2026-09-15.
			name: "15W from its morning",
			cron: "0 0 17 15W * ?",
			from: utc(2026, 8, 14, 9, 0),
			want: []time.Time{utc(2026, 8, 14, 17, 0), utc(2026, 9, 15, 17, 0)},
		},
		{
			// go-quartz: 2026-09-15 09:00 after the first fire on the 14th.
			name: "15W twice a day",
			cron: "0 0 9,17 15W * ?",
			from: utc(2026, 8, 13, 0, 0),
			want: []time.Time{utc(2026, 8, 14, 9, 0), utc(2026, 8, 14, 17, 0), utc(2026, 9, 15, 9, 0)},
		},
		{
			// Saturday the 1st: Monday the 3rd.
			name: "1W from its morning",
			cron: "0 0 17 1W * ?",
			from: utc(2026, 8, 3, 9, 0),
			want: []time.Time{utc(2026, 8, 3, 17, 0)},
		},
		{
			// 31W is the last day in a 30-day month; Sunday 31 May: Friday the 29th.
			name: "31W from its morning",
			cron: "0 0 17 31W * ?",
			from: utc(2026, 4, 30, 9, 0),
			want: []time.Time{utc(2026, 4, 30, 17, 0), utc(2026, 5, 29, 17, 0)},
		},
		{
			// Monday the 31st. go-quartz: 2026-09-30 09:00 after 09:00 on the 31st.
			name: "LW twice a day",
			cron: "0 0 9,17 LW * ?",
			from: utc(2026, 8, 30, 0, 0),
			want: []time.Time{utc(2026, 8, 31, 9, 0), utc(2026, 8, 31, 17, 0)},
		},
		{
			// Saturday 2 September 2028: Friday the 1st, after August, which the
			// cron does not name. go-quartz: 2028-11-02 09:00 after 09:00 on the 1st.
			name: "2W on the 1st after a month the cron does not name",
			cron: "0 0 9,17 2W 4,6,9,11 ?",
			from: utc(2028, 6, 3, 0, 0),
			want: []time.Time{utc(2028, 9, 1, 9, 0), utc(2028, 9, 1, 17, 0), utc(2028, 11, 2, 9, 0)},
		},
		{
			// Saturday 2 January 2027: Friday the 1st, after December 2026,
			// which the cron does not name. go-quartz loses 12:00 on the 1st.
			name: "2W on the 1st of the cron's last month",
			cron: "0 0 0,12 2W 1/3 * 2025-2027",
			from: utc(2026, 12, 1, 0, 0),
			want: []time.Time{utc(2027, 1, 1, 0, 0), utc(2027, 1, 1, 12, 0), utc(2027, 4, 2, 0, 0)},
		},
		{
			name:    "2W on the 1st of the cron's last date",
			cron:    "0 0 0,12 2W 1 * 2025-2027",
			from:    utc(2026, 12, 1, 0, 0),
			want:    []time.Time{utc(2027, 1, 1, 0, 0), utc(2027, 1, 1, 12, 0)},
			expired: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, time.UTC), tc)
		})
	}
}

// TestTriggerFiresHourZeroOfAWDayWhereClocksFallBackAtItsMidnight pins that
// the trigger New builds fires hour 0 of an nW day whose clocks fall back at
// midnight once, in its first pass, before the change, as any repeated hour
// (see TestTriggerFiresARepeatedHourInItsFirstPassEastOfUTC).
func TestTriggerFiresHourZeroOfAWDayWhereClocksFallBackAtItsMidnight(t *testing.T) {
	eest := time.FixedZone("EEST", 3*60*60) // the zone before the change
	eet := time.FixedZone("EET", 2*60*60)   // the zone after it
	tests := []struct {
		fireCase
		zone string
	}{
		{fireCase{
			// Friday 29 October 2021: 01:00 EEST falls back to 00:00 EET.
			name: "hour 0 in Amman",
			cron: "0 0 0 29W 10 ?",
			from: time.Date(2021, 10, 1, 0, 0, 0, 0, eest),
			want: []time.Time{time.Date(2021, 10, 29, 0, 0, 0, 0, eest), time.Date(2022, 10, 28, 0, 0, 0, 0, eest)},
		}, "Asia/Amman"},
		{fireCase{
			name: "hours 0 and 12 in Amman",
			cron: "0 0 0,12 29W 10 ?",
			from: time.Date(2021, 10, 1, 0, 0, 0, 0, eest),
			want: []time.Time{
				time.Date(2021, 10, 29, 0, 0, 0, 0, eest), time.Date(2021, 10, 29, 12, 0, 0, 0, eet),
				time.Date(2022, 10, 28, 0, 0, 0, 0, eest),
			},
		}, "Asia/Amman"},
		{fireCase{
			// Friday 23 October 2015: 01:00 EEST falls back to 00:00 EET.
			name: "hours 0 and 12 in Gaza",
			cron: "0 0 0,12 23W 10 ?",
			from: time.Date(2015, 10, 1, 0, 0, 0, 0, eest),
			want: []time.Time{
				time.Date(2015, 10, 23, 0, 0, 0, 0, eest), time.Date(2015, 10, 23, 12, 0, 0, 0, eet),
				time.Date(2016, 10, 24, 0, 0, 0, 0, eest),
			},
		}, "Asia/Gaza"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			loc, err := time.LoadLocation(tc.zone)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			checkFires(t, builtTrigger(t, tc.cron, loc), tc.fireCase)
		})
	}
}

// TestTriggerSkipsAWDayItsZoneSkips pins that the trigger New builds does not
// fire an nW cron in a month whose W day the zone skips, and does not move the
// fires onto another date. Pacific/Apia skipped Friday 2011-12-30: 23:59:59 on
// the 29th, at -10, was followed by 00:00 on the 31st, at +14. time.Date turns
// the 30th into a time on the 29th or the 31st.
func TestTriggerSkipsAWDayItsZoneSkips(t *testing.T) {
	apia := loadLocation(t, "Pacific/Apia")
	at := func(y int, m time.Month, d, h, min int) time.Time {
		return time.Date(y, m, d, h, min, 0, 0, apia)
	}
	tests := []fireCase{
		{
			// Sunday 2012-12-30: Monday the 31st. Before: Saturday
			// 2011-12-31 17:00.
			name: "30W in December",
			cron: "0 0 9,17 30W 12 ?",
			from: at(2011, 12, 1, 0, 0),
			want: []time.Time{at(2012, 12, 31, 9, 0), at(2012, 12, 31, 17, 0)},
		},
		{
			// Saturday 2011-12-31: Friday the 30th, skipped. Before: Saturday
			// 2011-12-31 23:30.
			name: "31W from the day after the skipped day",
			cron: "0 30 23 31W * ?",
			from: at(2011, 12, 31, 0, 0),
			want: []time.Time{at(2012, 1, 31, 23, 30)},
		},
		{
			// Saturday 2011-12-31: Friday the 30th, skipped. Before: Saturday
			// 2011-12-31 01:00.
			name: "LW in the month of the skipped day",
			cron: "0 0 1 LW * ?",
			from: at(2011, 12, 28, 0, 0),
			want: []time.Time{at(2012, 1, 31, 1, 0)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, apia), tc)
		})
	}
}

// TestStartOfDay pins the first instant of a date where daylight saving skips
// or repeats its midnight.
func TestStartOfDay(t *testing.T) {
	tests := []struct {
		name string
		zone string
		day  time.Time // noon on the date, in a fixed zone of that noon
		want time.Time
	}{
		{
			name: "no change",
			zone: "Europe/Zurich",
			day:  time.Date(2026, 1, 15, 12, 0, 0, 0, time.FixedZone("CET", 3600)),
			want: time.Date(2026, 1, 15, 0, 0, 0, 0, time.FixedZone("CET", 3600)),
		},
		{
			// Midnight skipped west of UTC: time.Date gives 23:00 CST on the 7th.
			name: "skipped midnight in Havana",
			zone: "America/Havana",
			day:  time.Date(2026, 3, 8, 12, 0, 0, 0, time.FixedZone("CDT", -4*3600)),
			want: time.Date(2026, 3, 8, 1, 0, 0, 0, time.FixedZone("CDT", -4*3600)),
		},
		{
			// Midnight skipped east of UTC: time.Date gives the change.
			name: "skipped midnight in Tehran",
			zone: "Asia/Tehran",
			day:  time.Date(2020, 3, 21, 12, 0, 0, 0, time.FixedZone("+0430", 4*3600+1800)),
			want: time.Date(2020, 3, 21, 1, 0, 0, 0, time.FixedZone("+0430", 4*3600+1800)),
		},
		{
			// Midnight repeated east of UTC: time.Date gives the second pass.
			name: "repeated midnight in Amman",
			zone: "Asia/Amman",
			day:  time.Date(2021, 10, 29, 12, 0, 0, 0, time.FixedZone("EET", 2*3600)),
			want: time.Date(2021, 10, 29, 0, 0, 0, 0, time.FixedZone("EEST", 3*3600)),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			day := tc.day.In(loadLocation(t, tc.zone))
			if got := startOfDay(day); !got.Equal(tc.want) {
				t.Errorf("expected %v, got %v", tc.want, got)
			}
		})
	}
}

// TestNearestWeekday pins the day of the month nW names, by the Quartz rules:
// the weekday nearest the nth, or the last day of a shorter month, never in
// another month.
func TestNearestWeekday(t *testing.T) {
	tests := []struct {
		name  string
		year  int
		month time.Month
		n     int
		want  int
	}{
		{name: "a weekday is itself", year: 2026, month: time.January, n: 15, want: 15},              // Thursday
		{name: "Saturday moves back to Friday", year: 2026, month: time.August, n: 15, want: 14},     // Saturday the 15th
		{name: "Sunday moves on to Monday", year: 2026, month: time.March, n: 15, want: 16},          // Sunday the 15th
		{name: "Saturday the 1st moves on to Monday", year: 2026, month: time.August, n: 1, want: 3}, // Saturday the 1st
		{name: "Sunday the 1st moves on to Monday", year: 2026, month: time.February, n: 1, want: 2}, // Sunday the 1st
		{name: "Sunday the last day moves back to Friday", year: 2026, month: time.May, n: 31, want: 29},
		{name: "Saturday the last day moves back to Friday", year: 2026, month: time.October, n: 31, want: 30},
		{name: "n past a 30-day month is its last day", year: 2026, month: time.June, n: 31, want: 30}, // Tuesday the 30th
		{name: "n past February is its last day", year: 2026, month: time.February, n: 30, want: 27},   // Saturday the 28th
		{name: "n past a leap February is its last day", year: 2028, month: time.February, n: 31, want: 29},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := nearestWeekday(tc.year, tc.month, tc.n); got != tc.want {
				t.Errorf("expected %d, got %d", tc.want, got)
			}
		})
	}
}

// TestTriggerFires2WOnTheFirstOfAMonthItEntersFromOneTheCronDoesNotName pins
// that the trigger New builds fires 2W on Friday the 1st, when the 2nd is a
// Saturday, in a month it enters from a month or year the cron does not name.
// go-quartz skips that month, and after the month field wraps, it looks in the
// year it left.
func TestTriggerFires2WOnTheFirstOfAMonthItEntersFromOneTheCronDoesNotName(t *testing.T) {
	tests := []fireCase{
		{
			// Saturday 2 May 2026: Friday the 1st. go-quartz: 2027-05-03.
			name: "Friday the 1st",
			cron: "0 0 17 2W 5 ?",
			from: utc(2026, 4, 20, 0, 0),
			want: []time.Time{utc(2026, 5, 1, 17, 0)},
		},
		{
			// Saturday 2 February 2030, so go-quartz skips Monday 3 February 2031,
			// and fires on 2032-02-02.
			name: "the same month in the year it left",
			cron: "0 0 17 2W 2 ?",
			from: utc(2030, 7, 1, 0, 0),
			want: []time.Time{utc(2031, 2, 3, 17, 0)},
		},
		{
			// go-quartz: 2044-02-02.
			name: "the first year the year field names",
			cron: "0 0 17 2W * ? 2044",
			from: utc(2029, 8, 18, 0, 0),
			want: []time.Time{utc(2044, 1, 1, 17, 0)},
		},
		{
			// go-quartz: 2027-02-02.
			name: "the next year the year field names",
			cron: "0 0 17 2W * ? 2027,2030",
			from: utc(2026, 3, 10, 0, 0),
			want: []time.Time{utc(2027, 1, 1, 17, 0)},
		},
		{
			// From the morning of the W day itself, as after a restart; the
			// year field does not name the year before. go-quartz: 2027-02-02.
			name: "from the morning of the 1st",
			cron: "0 0 17 2W * ? 2027",
			from: utc(2027, 1, 1, 10, 0),
			want: []time.Time{utc(2027, 1, 1, 17, 0), utc(2027, 2, 2, 17, 0)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, time.UTC), tc)
		})
	}
}

// TestTriggerFiresEveryHourOfAnLWOrHashDay pins that the trigger New builds
// moves from 23:00 on an L, W or # day of a cron with hour `*` or `?` to the
// next such day. go-quartz bounds the hour at 59, so it steps from 23 to 24,
// which time.Date turns into 00:00 the next day, a date the cron does not name.
func TestTriggerFiresEveryHourOfAnLWOrHashDay(t *testing.T) {
	santiago, err := time.LoadLocation("America/Santiago")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	at := func(y int, m time.Month, d, h, min int) time.Time {
		return time.Date(y, m, d, h, min, 0, 0, santiago)
	}
	tests := []struct {
		fireCase
		loc *time.Location
	}{
		// go-quartz: 2026-10-01 00:00.
		{fireCase{name: "L from its last hour", cron: "0 0 * L * ?",
			from: utc(2026, 9, 30, 23, 0), want: []time.Time{utc(2026, 10, 31, 0, 0)}}, time.UTC},
		{fireCase{name: "L from the day before", cron: "0 0 * L * ?",
			from: utc(2026, 9, 29, 23, 0), want: []time.Time{utc(2026, 9, 30, 0, 0)}}, time.UTC},
		// go-quartz: 2026-10-30 00:00.
		{fireCase{name: "L-2 from its last hour", cron: "0 0 * L-2 * ?",
			from: utc(2026, 10, 29, 23, 0), want: []time.Time{utc(2026, 11, 28, 0, 0)}}, time.UTC},
		// go-quartz: 2026-11-01 00:00.
		{fireCase{name: "last Saturday from its last hour", cron: "0 0 * ? * 7L",
			from: utc(2026, 10, 31, 23, 0), want: []time.Time{utc(2026, 11, 28, 0, 0)}}, time.UTC},
		// go-quartz: 2026-10-06 00:00.
		{fireCase{name: "first Monday from its last hour", cron: "0 0 * ? * 2#1",
			from: utc(2026, 10, 5, 23, 30), want: []time.Time{utc(2026, 11, 2, 0, 0)}}, time.UTC},
		// Thursday the 15th. go-quartz: 2026-01-16 00:00.
		{fireCase{name: "15W from its last hour", cron: "0 0 * 15W * ?",
			from: utc(2026, 1, 15, 23, 0), want: []time.Time{utc(2026, 2, 16, 0, 0)}}, time.UTC},
		{fireCase{name: "1W from the day before", cron: "0 0 * 1W * ?",
			from: utc(2026, 9, 30, 23, 0), want: []time.Time{utc(2026, 10, 1, 0, 0)}}, time.UTC},
		// Santiago skips midnight on Sunday 2026-09-06: the day starts at 01:00.
		{fireCase{name: "first Sunday where daylight saving skips its midnight", cron: "0 0 * ? * 1#1",
			from: at(2026, 9, 5, 23, 0), want: []time.Time{at(2026, 9, 6, 1, 0)}}, santiago},
		// go-quartz: 2026-09-07 00:00.
		{fireCase{name: "first Sunday from its last hour in Santiago", cron: "0 0 * ? * 1#1",
			from: at(2026, 9, 6, 23, 0), want: []time.Time{at(2026, 10, 4, 0, 0)}}, santiago},
		// go-quartz reads an hour field of `?` as `*`. go-quartz: 2025-07-01 00:00.
		{fireCase{name: "hour ? on L from its last hour", cron: "0 0 ? L * ?",
			from: utc(2025, 6, 30, 23, 0), want: []time.Time{utc(2025, 7, 31, 0, 0)}}, time.UTC},
		// go-quartz: 2026-10-06 00:00.
		{fireCase{name: "hour ? on the first Monday from its last hour", cron: "0 0 ? ? * 2#1",
			from: utc(2026, 10, 5, 23, 30), want: []time.Time{utc(2026, 11, 2, 0, 0)}}, time.UTC},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, tc.loc), tc.fireCase)
		})
	}
}

// triggerFunc is a quartz.Trigger that returns the fires of a func.
type triggerFunc func(prev int64) (int64, error)

func (f triggerFunc) NextFireTime(prev int64) (int64, error) { return f(prev) }
func (f triggerFunc) Description() string                    { return "triggerFunc" }

// TestTriggerSearchesOnFromAWrongFireInTheSameMonth pins that the search moves
// forward when go-quartz returns a wrong date in the month it searched from,
// whose first instant the search must not go back to: it goes on from the day
// after the wrong fire. go-quartz does this
// where daylight saving skips midnight: `0 0 0 1,31 * ?` in America/Asuncion
// from 2023-09-28 fires on 30 September at 23:00.
func TestTriggerSearchesOnFromAWrongFireInTheSameMonth(t *testing.T) {
	tr, err := newCronTrigger("0 0 0 31 * ?", time.UTC)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	from, wrong, right := utc(2027, 3, 10, 0, 0), utc(2027, 3, 15, 0, 0), utc(2027, 3, 31, 0, 0)
	tr.quartz.Trigger = triggerFunc(func(prev int64) (int64, error) {
		switch prev {
		case from.UnixNano():
			return wrong.UnixNano(), nil
		case utc(2027, 3, 16, 0, 0).UnixNano(): // the day after the wrong fire
			return right.UnixNano(), nil
		}
		return 0, fmt.Errorf("unexpected search from %v", time.Unix(0, prev).UTC())
	})
	checkFires(t, tr, fireCase{from: from, want: []time.Time{right}})
}

// TestTriggerFindsTheFirstFireOfAWDayInFewSearches pins that the search for a
// W day's first fire starts at the instant before that day, not earlier: from
// noon the day before, an every-second cron would ask go-quartz once for each
// second of that afternoon, 43,200 times.
func TestTriggerFindsTheFirstFireOfAWDayInFewSearches(t *testing.T) {
	tr, err := newCronTrigger("* * * 15W * ?", time.UTC)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	everyDay, calls := tr.everyDay.Trigger, 0
	tr.everyDay.Trigger = triggerFunc(func(prev int64) (int64, error) {
		calls++
		return everyDay.NextFireTime(prev)
	})
	// Saturday 15 August 2026: Friday the 14th.
	checkFires(t, tr, fireCase{from: utc(2026, 8, 1, 0, 0), want: []time.Time{utc(2026, 8, 14, 0, 0)}})
	if calls > 2 {
		t.Errorf("expected at most 2 searches of the cron with day of month `*`, got %d", calls)
	}
}

// TestTriggerSearchesPastAMidnightDaylightSavingSkips pins that a cron fires
// again after a change that skips its midnight. America/Santiago skips
// midnight on 2025-09-07: go-quartz moves the fires of hour 0 on the 7th to
// 23:00 on the 6th, a date these crons do not name, and finds no fire after
// them. The first of them moves on to 01:00, after the gap; the others are
// not fired.
func TestTriggerSearchesPastAMidnightDaylightSavingSkips(t *testing.T) {
	santiago, err := time.LoadLocation("America/Santiago")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	at := func(y int, m time.Month, d, h, min int) time.Time {
		return time.Date(y, m, d, h, min, 0, 0, santiago)
	}
	tests := []fireCase{
		{
			name: "hour 0 of every 7th",
			cron: "0 * 0 7 * ?",
			from: at(2025, 9, 1, 0, 0),
			want: []time.Time{at(2025, 9, 7, 1, 0), at(2025, 10, 7, 0, 0), at(2025, 10, 7, 0, 1)},
		},
		{
			// The 7th starts at 01:00, which fires itself.
			name: "hours 0 and 1 of every 7th",
			cron: "0 0 0,1 7 * ?",
			from: at(2025, 9, 1, 0, 0),
			want: []time.Time{at(2025, 9, 7, 1, 0), at(2025, 10, 7, 0, 0)},
		},
		{
			name: "hour 0 of 7 September",
			cron: "* * 0 7 9 ?",
			from: at(2025, 9, 1, 0, 0),
			want: []time.Time{at(2025, 9, 7, 1, 0), at(2026, 9, 7, 0, 0)},
		},
		{
			// With hour `*` asked for as 0-23, go-quartz does not step to
			// hour 24 after 23:56, the Sunday whose midnight is skipped.
			name: "every hour of Saturdays",
			cron: "0 0,30,56 * ? * 7",
			from: at(2025, 9, 6, 23, 30),
			want: []time.Time{at(2025, 9, 6, 23, 56), at(2025, 9, 13, 0, 0)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, santiago), tc)
		})
	}
}

// TestTriggerKeepsTheHourDaylightSavingMoves pins that the trigger checks a
// fire's date only: 02:30 does not exist in Zurich on the spring-forward day,
// and go-quartz fires at 03:30 instead, as it should.
func TestTriggerKeepsTheHourDaylightSavingMoves(t *testing.T) {
	zurich, err := time.LoadLocation("Europe/Zurich")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	at := func(d, h int) time.Time { return time.Date(2027, 3, d, h, 30, 0, 0, zurich) }
	checkFires(t, builtTrigger(t, "0 30 2 * * ?", zurich), fireCase{
		from: at(27, 12),
		want: []time.Time{at(28, 3), at(29, 2)},
	})
}

// loadLocation returns the time zone name, failing the test when it cannot.
func loadLocation(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return loc
}

// Fixed zones that name the offsets the daylight saving tests expect.
var (
	est    = time.FixedZone("EST", -5*3600)
	edt    = time.FixedZone("EDT", -4*3600)
	minus1 = time.FixedZone("-01", -3600)
	minus3 = time.FixedZone("-03", -3*3600)
	minus4 = time.FixedZone("-04", -4*3600)
)

// TestTriggerFiresAfterADaylightSavingGap pins that a search starting in the
// last hour before a change that skips an hour fires after the change. West
// of UTC, go-quartz puts a fire in the skipped hour an hour early, before the
// time it searched from, and reports expired.
func TestTriggerFiresAfterADaylightSavingGap(t *testing.T) {
	newYork := loadLocation(t, "America/New_York")
	azores := loadLocation(t, "Atlantic/Azores")
	santiago := loadLocation(t, "America/Santiago")
	berlin := loadLocation(t, "Europe/Berlin")
	havana := loadLocation(t, "America/Havana")
	cet := time.FixedZone("CET", 3600)
	cest := time.FixedZone("CEST", 2*3600)
	cst := time.FixedZone("CST", -5*3600)
	cdt := time.FixedZone("CDT", -4*3600)
	tests := []struct {
		fireCase
		loc *time.Location
	}{
		{
			// New York skips 02:00 EST to 03:00 EDT on 2026-03-08.
			fireCase: fireCase{
				name: "every 5 minutes",
				cron: "0 */5 * * * ?",
				from: time.Date(2026, 3, 8, 1, 55, 0, 0, est),
				want: []time.Time{time.Date(2026, 3, 8, 3, 0, 0, 0, edt), time.Date(2026, 3, 8, 3, 5, 0, 0, edt)},
			},
			loc: newYork,
		},
		{
			fireCase: fireCase{
				name: "every half hour",
				cron: "0 0,30 * * * ?",
				from: time.Date(2026, 3, 8, 1, 30, 0, 0, est),
				want: []time.Time{time.Date(2026, 3, 8, 3, 0, 0, 0, edt)},
			},
			loc: newYork,
		},
		{
			// The first fire after the change is not at the change.
			fireCase: fireCase{
				name: "minutes 15 and 45",
				cron: "0 15,45 * * * ?",
				from: time.Date(2026, 3, 8, 1, 50, 0, 0, est),
				want: []time.Time{time.Date(2026, 3, 8, 3, 15, 0, 0, edt)},
			},
			loc: newYork,
		},
		{
			// The Azores skip midnight, -01 to +00, on 2026-03-29.
			fireCase: fireCase{
				name: "every half hour at midnight",
				cron: "0 0,30 * * * ?",
				from: time.Date(2026, 3, 28, 23, 30, 0, 0, minus1),
				want: []time.Time{utc(2026, 3, 29, 1, 0), utc(2026, 3, 29, 1, 30)},
			},
			loc: azores,
		},
		{
			// Santiago skips midnight, -04 to -03, on 2025-09-07.
			fireCase: fireCase{
				name: "every half hour at midnight in Santiago",
				cron: "0 0,30 * * * ?",
				from: time.Date(2025, 9, 6, 23, 0, 0, 0, minus4),
				want: []time.Time{
					time.Date(2025, 9, 6, 23, 30, 0, 0, minus4),
					time.Date(2025, 9, 7, 1, 0, 0, 0, minus3), time.Date(2025, 9, 7, 1, 30, 0, 0, minus3),
				},
			},
			loc: santiago,
		},
		{
			// Berlin skips 02:00 CET to 03:00 CEST on 2026-03-29. East of
			// UTC, go-quartz gets it right.
			fireCase: fireCase{
				name: "every 5 minutes in Berlin",
				cron: "0 */5 * * * ?",
				from: time.Date(2026, 3, 29, 1, 55, 0, 0, cet),
				want: []time.Time{time.Date(2026, 3, 29, 3, 0, 0, 0, cest), time.Date(2026, 3, 29, 3, 5, 0, 0, cest)},
			},
			loc: berlin,
		},
		{
			// Havana skips midnight, CST to CDT, on 2026-03-08.
			fireCase: fireCase{
				name: "every half hour at midnight in Havana",
				cron: "0 0,30 * * * ?",
				from: time.Date(2026, 3, 7, 23, 30, 0, 0, cst),
				want: []time.Time{time.Date(2026, 3, 8, 1, 0, 0, 0, cdt), time.Date(2026, 3, 8, 1, 30, 0, 0, cdt)},
			},
			loc: havana,
		},
		{
			fireCase: fireCase{
				name:    "a cron with no fire after the change still expires",
				cron:    "0 */5 1 8 3 ? 2026",
				from:    time.Date(2026, 3, 8, 1, 55, 0, 0, est),
				expired: true,
			},
			loc: newYork,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, tc.loc), tc.fireCase)
		})
	}
}

// TestTriggerFiresInARepeatedHour pins that a search starting in the second
// pass of an hour that a change repeats fires in that pass. West of UTC,
// go-quartz puts a wall time of the repeated hour in its first pass, before
// the time it searched from, and reports expired. A run that goes on from the
// first pass does not fire the hour again.
func TestTriggerFiresInARepeatedHour(t *testing.T) {
	newYork := loadLocation(t, "America/New_York")
	santiago := loadLocation(t, "America/Santiago")
	tests := []struct {
		fireCase
		loc *time.Location
	}{
		{
			// New York repeats 01:00 to 02:00, EDT then EST, on 2026-11-01.
			fireCase: fireCase{
				name: "every 5 minutes",
				cron: "0 */5 * * * ?",
				from: time.Date(2026, 11, 1, 1, 0, 0, 0, est),
				want: []time.Time{time.Date(2026, 11, 1, 1, 5, 0, 0, est), time.Date(2026, 11, 1, 1, 10, 0, 0, est)},
			},
			loc: newYork,
		},
		{
			// From the last fire of the repeated hour, the next is after it.
			fireCase: fireCase{
				name: "every 5 minutes from the end of the hour",
				cron: "0 */5 * * * ?",
				from: time.Date(2026, 11, 1, 1, 55, 0, 0, est),
				want: []time.Time{time.Date(2026, 11, 1, 2, 0, 0, 0, est)},
			},
			loc: newYork,
		},
		{
			fireCase: fireCase{
				name: "every 5 minutes from the first pass",
				cron: "0 */5 * * * ?",
				from: time.Date(2026, 11, 1, 1, 50, 0, 0, edt),
				want: []time.Time{time.Date(2026, 11, 1, 1, 55, 0, 0, edt), time.Date(2026, 11, 1, 2, 0, 0, 0, est)},
			},
			loc: newYork,
		},
		{
			// Santiago repeats 23:00 to 24:00, -03 then -04, on 2026-04-04.
			fireCase: fireCase{
				name: "every minute before midnight",
				cron: "0 * * * * ?",
				from: time.Date(2026, 4, 4, 23, 0, 0, 0, minus4),
				want: []time.Time{time.Date(2026, 4, 4, 23, 1, 0, 0, minus4)},
			},
			loc: santiago,
		},
		{
			fireCase: fireCase{
				name: "every minute from the first pass",
				cron: "0 * * * * ?",
				from: time.Date(2026, 4, 4, 23, 59, 0, 0, minus3),
				want: []time.Time{time.Date(2026, 4, 5, 0, 0, 0, 0, minus4)},
			},
			loc: santiago,
		},
		{
			fireCase: fireCase{
				name:    "a cron with no fire left in the hour still expires",
				cron:    "0 */5 1 1 11 ? 2026",
				from:    time.Date(2026, 11, 1, 1, 55, 0, 0, est),
				expired: true,
			},
			loc: newYork,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, tc.loc), tc.fireCase)
		})
	}
}

// TestTriggerMovesAFireInASkippedHourForward pins that a fire at a wall time
// that a change skips comes the length of the gap later, as in Java Quartz and
// java.time. West of UTC, go-quartz puts it the length of the gap early, in
// the hour before the change, a time the cron may not name, on a date it may
// not name. A cron with several fires in the skipped hour keeps only the
// first. East of UTC, go-quartz moves the fire forward itself.
func TestTriggerMovesAFireInASkippedHourForward(t *testing.T) {
	newYork := loadLocation(t, "America/New_York")
	santiago := loadLocation(t, "America/Santiago")
	asuncion := loadLocation(t, "America/Asuncion")
	nuuk := loadLocation(t, "America/Nuuk")
	berlin := loadLocation(t, "Europe/Berlin")
	cairo := loadLocation(t, "Africa/Cairo")
	beirut := loadLocation(t, "Asia/Beirut")
	apia := loadLocation(t, "Pacific/Apia")
	tests := []struct {
		fireCase
		loc *time.Location
	}{
		{
			// New York skips 02:00 EST to 03:00 EDT on 2026-03-08.
			// go-quartz: 01:30 EST.
			fireCase: fireCase{
				name: "02:30 in New York",
				cron: "0 30 2 * * ?",
				from: time.Date(2026, 3, 7, 12, 0, 0, 0, est),
				want: []time.Time{time.Date(2026, 3, 8, 3, 30, 0, 0, edt), time.Date(2026, 3, 9, 2, 30, 0, 0, edt)},
			},
			loc: newYork,
		},
		{
			// 02:30 moves to 03:30, which fires once.
			fireCase: fireCase{
				name: "02:30 and 03:30 in New York",
				cron: "0 30 2,3 * * ?",
				from: time.Date(2026, 3, 7, 12, 0, 0, 0, est),
				want: []time.Time{time.Date(2026, 3, 8, 3, 30, 0, 0, edt), time.Date(2026, 3, 9, 2, 30, 0, 0, edt)},
			},
			loc: newYork,
		},
		{
			// Santiago skips midnight, -04 to -03, on Sunday 2025-09-07.
			// go-quartz: Saturday 23:00 -04, a day the cron does not name.
			fireCase: fireCase{
				name: "Sunday midnight in Santiago",
				cron: "0 0 0 ? * SUN",
				from: time.Date(2025, 9, 5, 0, 0, 0, 0, minus4),
				want: []time.Time{time.Date(2025, 9, 7, 1, 0, 0, 0, minus3), time.Date(2025, 9, 14, 0, 0, 0, 0, minus3)},
			},
			loc: santiago,
		},
		{
			// go-quartz: Saturday 23:00 -04, a day the cron does not name,
			// which the trigger does not check for 1#1.
			fireCase: fireCase{
				name: "first Sunday midnight in Santiago",
				cron: "0 0 0 ? * 1#1",
				from: time.Date(2025, 9, 5, 0, 0, 0, 0, minus4),
				want: []time.Time{time.Date(2025, 9, 7, 1, 0, 0, 0, minus3), time.Date(2025, 10, 5, 0, 0, 0, 0, minus3)},
			},
			loc: santiago,
		},
		{
			// go-quartz: Saturday 23:00 -04, a second fire on the 6th.
			fireCase: fireCase{
				name: "every midnight in Santiago",
				cron: "0 0 0 * * ?",
				from: time.Date(2025, 9, 5, 12, 0, 0, 0, minus4),
				want: []time.Time{
					time.Date(2025, 9, 6, 0, 0, 0, 0, minus4), time.Date(2025, 9, 7, 1, 0, 0, 0, minus3),
					time.Date(2025, 9, 8, 0, 0, 0, 0, minus3),
				},
			},
			loc: santiago,
		},
		{
			// Asuncion skips midnight, -04 to -03, on 2023-10-01.
			// go-quartz: 30 September at 23:00 -04.
			fireCase: fireCase{
				name: "midnight on the 1st in Asuncion",
				cron: "0 0 0 1 * ?",
				from: time.Date(2023, 9, 15, 0, 0, 0, 0, minus4),
				want: []time.Time{time.Date(2023, 10, 1, 1, 0, 0, 0, minus3), time.Date(2023, 11, 1, 0, 0, 0, 0, minus3)},
			},
			loc: asuncion,
		},
		{
			// Nuuk skips Saturday 23:00, -02 to -01, on 2024-03-30: the fire
			// moves on to Sunday, a day the cron does not name.
			fireCase: fireCase{
				name: "Saturday 23:30 in Nuuk",
				cron: "0 30 23 ? * SAT",
				from: time.Date(2024, 3, 28, 0, 0, 0, 0, nuuk),
				want: []time.Time{time.Date(2024, 3, 31, 0, 30, 0, 0, minus1), time.Date(2024, 4, 6, 23, 30, 0, 0, minus1)},
			},
			loc: nuuk,
		},
		{
			// Berlin skips 02:00 CET to 03:00 CEST on 2026-03-29.
			fireCase: fireCase{
				name: "02:00 and 02:30 in Berlin",
				cron: "0 0,30 2 * * ?",
				from: time.Date(2026, 3, 28, 12, 0, 0, 0, berlin),
				want: []time.Time{time.Date(2026, 3, 29, 3, 0, 0, 0, berlin), time.Date(2026, 3, 30, 2, 0, 0, 0, berlin)},
			},
			loc: berlin,
		},
		{
			// Cairo skips midnight, EET to EEST, on 2026-04-24.
			fireCase: fireCase{
				name: "00:00 and 00:30 in Cairo",
				cron: "0 0,30 0 * * ?",
				from: time.Date(2026, 4, 23, 12, 0, 0, 0, cairo),
				want: []time.Time{time.Date(2026, 4, 24, 1, 0, 0, 0, cairo), time.Date(2026, 4, 25, 0, 0, 0, 0, cairo)},
			},
			loc: cairo,
		},
		{
			// Beirut skips midnight, EET to EEST, on 2026-03-29.
			fireCase: fireCase{
				name: "00:00 and 00:30 in Beirut",
				cron: "0 0,30 0 * * ?",
				from: time.Date(2026, 3, 28, 12, 0, 0, 0, beirut),
				want: []time.Time{time.Date(2026, 3, 29, 1, 0, 0, 0, beirut), time.Date(2026, 3, 30, 0, 0, 0, 0, beirut)},
			},
			loc: beirut,
		},
		{
			// Pacific/Apia skipped Friday 2011-12-30, -10 to +14: the fire
			// moves onto Saturday the 31st, a day the cron does not name.
			fireCase: fireCase{
				name: "noon on 30 December in Apia",
				cron: "0 0 12 30 12 ?",
				from: time.Date(2011, 12, 1, 0, 0, 0, 0, apia),
				want: []time.Time{time.Date(2011, 12, 31, 12, 0, 0, 0, apia), time.Date(2012, 12, 30, 12, 0, 0, 0, apia)},
			},
			loc: apia,
		},
		{
			fireCase: fireCase{
				name: "noon on Fridays in December in Apia",
				cron: "0 0 12 ? 12 FRI",
				from: time.Date(2011, 12, 23, 12, 0, 0, 0, apia),
				want: []time.Time{time.Date(2011, 12, 31, 12, 0, 0, 0, apia), time.Date(2012, 12, 7, 12, 0, 0, 0, apia)},
			},
			loc: apia,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, tc.loc), tc.fireCase)
		})
	}
}

// TestTriggerFiresTheWeekdaysOfAMonthWhoseFirstMidnightIsSkipped pins that a
// cron that names days of the week fires on the 1st where a change skips its
// midnight east of UTC: a fire in the skipped hour comes the length of the gap
// later. go-quartz skips the 1st, and the search that goes on from the start
// of the month starts after the gap, where time.Date puts the skipped
// midnight, past the fire the gap moved.
func TestTriggerFiresTheWeekdaysOfAMonthWhoseFirstMidnightIsSkipped(t *testing.T) {
	cairo := loadLocation(t, "Africa/Cairo")
	damascus := loadLocation(t, "Asia/Damascus")
	amman := loadLocation(t, "Asia/Amman")
	tests := []struct {
		fireCase
		loc *time.Location
	}{
		{
			// Cairo skips midnight, EET to EEST, on Friday 2014-08-01.
			// Before: 2014-08-08 00:30.
			fireCase: fireCase{
				name: "Friday 00:30 in Cairo, chained from the Friday before",
				cron: "0 30 0 ? * FRI",
				from: time.Date(2014, 7, 25, 12, 0, 0, 0, cairo),
				want: []time.Time{time.Date(2014, 8, 1, 1, 30, 0, 0, cairo), time.Date(2014, 8, 8, 0, 30, 0, 0, cairo)},
			},
			loc: cairo,
		},
		{
			fireCase: fireCase{
				name: "Friday 00:30 in Cairo, from the minute before the change",
				cron: "0 30 0 ? * FRI",
				from: time.Date(2014, 7, 31, 23, 59, 0, 0, cairo),
				want: []time.Time{time.Date(2014, 8, 1, 1, 30, 0, 0, cairo), time.Date(2014, 8, 8, 0, 30, 0, 0, cairo)},
			},
			loc: cairo,
		},
		{
			// The skipped midnight comes at the change itself, the first
			// instant of the 1st.
			fireCase: fireCase{
				name: "Friday midnight in Cairo",
				cron: "0 0 0 ? * FRI",
				from: time.Date(2014, 7, 25, 12, 0, 0, 0, cairo),
				want: []time.Time{time.Date(2014, 8, 1, 1, 0, 0, 0, cairo), time.Date(2014, 8, 8, 0, 0, 0, 0, cairo)},
			},
			loc: cairo,
		},
		{
			// The cron does not name the 1st, so the search goes on from the
			// change.
			fireCase: fireCase{
				name: "Monday 00:30 in Cairo",
				cron: "0 30 0 ? * MON",
				from: time.Date(2014, 7, 28, 12, 0, 0, 0, cairo),
				want: []time.Time{time.Date(2014, 8, 4, 0, 30, 0, 0, cairo), time.Date(2014, 8, 11, 0, 30, 0, 0, cairo)},
			},
			loc: cairo,
		},
		{
			// Damascus skips midnight, EET to EEST, on Friday 2011-04-01.
			// Before: Monday 2011-04-04 00:30.
			fireCase: fireCase{
				name: "weekdays 00:30 in Damascus",
				cron: "0 30 0 ? * MON-FRI",
				from: time.Date(2011, 3, 31, 23, 59, 0, 0, damascus),
				want: []time.Time{time.Date(2011, 4, 1, 1, 30, 0, 0, damascus), time.Date(2011, 4, 4, 0, 30, 0, 0, damascus)},
			},
			loc: damascus,
		},
		{
			// Before: Monday 2011-04-04 00:30.
			fireCase: fireCase{
				name: "weekdays 00:30 every third month in Damascus",
				cron: "0 30 0 ? 1/3 MON-FRI",
				from: time.Date(2011, 1, 31, 12, 0, 0, 0, damascus),
				want: []time.Time{time.Date(2011, 4, 1, 1, 30, 0, 0, damascus), time.Date(2011, 4, 4, 0, 30, 0, 0, damascus)},
			},
			loc: damascus,
		},
		{
			// Amman skips midnight, EET to EEST, on Friday 2011-04-01.
			fireCase: fireCase{
				name: "weekdays 00:30 in Amman",
				cron: "0 30 0 ? * MON-FRI",
				from: time.Date(2011, 3, 31, 23, 59, 0, 0, amman),
				want: []time.Time{time.Date(2011, 4, 1, 1, 30, 0, 0, amman), time.Date(2011, 4, 4, 0, 30, 0, 0, amman)},
			},
			loc: amman,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, tc.loc), tc.fireCase)
		})
	}
}

// TestTriggerSearchesOnTheWallClockNearADaylightSavingChange pins that a
// search that starts near a change goes on in wall time, as Java Quartz does,
// even where go-quartz returns a fire and does not report expired: a fire in
// a skipped hour moves forward by the gap, and a search that starts in the
// second pass of a repeated hour fires in that pass. go-quartz skips a fire in
// the skipped hour that time.Date puts at or before the time it searched
// from, and fires in the first pass of a repeated hour before the time it
// searched from.
func TestTriggerSearchesOnTheWallClockNearADaylightSavingChange(t *testing.T) {
	newYork := loadLocation(t, "America/New_York")
	tests := []fireCase{
		{
			// New York skips 02:00 EST to 03:00 EDT on 2026-03-08.
			// go-quartz: 03-09 02:00.
			name: "02:00 from the hour before the gap",
			cron: "0 0 2 * * ?",
			from: time.Date(2026, 3, 8, 1, 30, 0, 0, est),
			want: []time.Time{time.Date(2026, 3, 8, 3, 0, 0, 0, edt), time.Date(2026, 3, 9, 2, 0, 0, 0, edt)},
		},
		{
			// go-quartz: 03-09 01:30, losing 02:30.
			name: "01:30 and 02:30",
			cron: "0 30 1,2 * * ?",
			from: time.Date(2026, 3, 8, 1, 0, 0, 0, est),
			want: []time.Time{
				time.Date(2026, 3, 8, 1, 30, 0, 0, est), time.Date(2026, 3, 8, 3, 30, 0, 0, edt),
				time.Date(2026, 3, 9, 1, 30, 0, 0, edt),
			},
		},
		{
			// The first fire in the skipped hour moves, not the next one
			// after from. go-quartz: 01:50 EST, then moved to 03:50 EDT.
			name: "02:00 and 02:50",
			cron: "0 0,50 2 * * ?",
			from: time.Date(2026, 3, 8, 1, 10, 0, 0, est),
			want: []time.Time{time.Date(2026, 3, 8, 3, 0, 0, 0, edt), time.Date(2026, 3, 9, 2, 0, 0, 0, edt)},
		},
		{
			// go-quartz: 03-09 02:30.
			name: "02:30 from after its wall time a gap early",
			cron: "0 30 2 * * ?",
			from: time.Date(2026, 3, 8, 1, 45, 0, 0, est),
			want: []time.Time{time.Date(2026, 3, 8, 3, 30, 0, 0, edt), time.Date(2026, 3, 9, 2, 30, 0, 0, edt)},
		},
		{
			// go-quartz reports expired.
			name:    "02:30 on the day of the gap only",
			cron:    "0 30 2 8 3 ? 2026",
			from:    time.Date(2026, 3, 8, 1, 45, 0, 0, est),
			want:    []time.Time{time.Date(2026, 3, 8, 3, 30, 0, 0, edt)},
			expired: true,
		},
		{
			// New York repeats 01:00 to 02:00, EDT then EST, on 2026-11-01.
			// go-quartz: 03:00 EST, as 01:45 EDT is before from.
			name: "01:45 from the second pass",
			cron: "0 0,45 1,3 * * ?",
			from: time.Date(2026, 11, 1, 1, 30, 0, 0, est),
			want: []time.Time{time.Date(2026, 11, 1, 1, 45, 0, 0, est), time.Date(2026, 11, 1, 3, 0, 0, 0, est)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, newYork), tc)
		})
	}
}

// TestTriggerFiresARepeatedHourInItsFirstPassEastOfUTC pins that a repeated
// hour fires once, in its first pass, east of UTC as west of it, as java.time
// keeps the earlier offset: the wall clock never goes back. East of UTC,
// go-quartz puts a wall time of the repeated hour in its second pass, so it
// fires there and skips the first pass. A search that starts in the second
// pass fires in that pass. nW and LW days follow the same rule.
func TestTriggerFiresARepeatedHourInItsFirstPassEastOfUTC(t *testing.T) {
	berlin := loadLocation(t, "Europe/Berlin")
	cairo := loadLocation(t, "Africa/Cairo")
	amman := loadLocation(t, "Asia/Amman")
	gaza := loadLocation(t, "Asia/Gaza")
	cest := time.FixedZone("CEST", 2*3600)
	cet := time.FixedZone("CET", 3600)
	eest := time.FixedZone("EEST", 3*3600)
	eet := time.FixedZone("EET", 2*3600)
	tests := []struct {
		fireCase
		loc *time.Location
	}{
		{
			// Berlin repeats 02:00 to 03:00, CEST then CET, on 2026-10-25.
			// go-quartz: 02:00 CET.
			fireCase: fireCase{
				name: "every 5 minutes from before the hour",
				cron: "0 */5 * * * ?",
				from: time.Date(2026, 10, 25, 1, 55, 0, 0, cest),
				want: []time.Time{time.Date(2026, 10, 25, 2, 0, 0, 0, cest), time.Date(2026, 10, 25, 2, 5, 0, 0, cest)},
			},
			loc: berlin,
		},
		{
			fireCase: fireCase{
				name: "every 5 minutes from the end of the first pass",
				cron: "0 */5 * * * ?",
				from: time.Date(2026, 10, 25, 2, 55, 0, 0, cest),
				want: []time.Time{time.Date(2026, 10, 25, 3, 0, 0, 0, cet)},
			},
			loc: berlin,
		},
		{
			fireCase: fireCase{
				name: "every 5 minutes from the second pass",
				cron: "0 */5 * * * ?",
				from: time.Date(2026, 10, 25, 2, 10, 0, 0, cet),
				want: []time.Time{time.Date(2026, 10, 25, 2, 15, 0, 0, cet)},
			},
			loc: berlin,
		},
		{
			// go-quartz: 02:30 CET.
			fireCase: fireCase{
				name: "02:30",
				cron: "0 30 2 * * ?",
				from: time.Date(2026, 10, 24, 12, 0, 0, 0, cest),
				want: []time.Time{time.Date(2026, 10, 25, 2, 30, 0, 0, cest), time.Date(2026, 10, 26, 2, 30, 0, 0, cet)},
			},
			loc: berlin,
		},
		{
			// Cairo repeats Thursday 23:00 to 24:00, EEST then EET, on
			// 2024-10-31. go-quartz: 23:30 EET.
			fireCase: fireCase{
				name: "23:30 on the 31st",
				cron: "0 30 23 31 10 ?",
				from: time.Date(2024, 10, 1, 0, 0, 0, 0, eest),
				want: []time.Time{time.Date(2024, 10, 31, 23, 30, 0, 0, eest)},
			},
			loc: cairo,
		},
		{
			fireCase: fireCase{
				name: "23:30 on 31W",
				cron: "0 30 23 31W 10 ?",
				from: time.Date(2024, 10, 1, 0, 0, 0, 0, eest),
				want: []time.Time{time.Date(2024, 10, 31, 23, 30, 0, 0, eest)},
			},
			loc: cairo,
		},
		{
			// Cairo repeated Thursday 23:00 to 24:00, EEST then EET, on
			// 2010-09-30, the LW day of September, after a gap on the 9th that
			// ended a break in daylight saving. Before: 23:30 EET.
			fireCase: fireCase{
				name: "23:30 on LW, from before an earlier gap",
				cron: "0 30 23 LW * ?",
				from: time.Date(2010, 9, 1, 0, 0, 0, 0, eet),
				want: []time.Time{time.Date(2010, 9, 30, 23, 30, 0, 0, eest), time.Date(2010, 10, 29, 23, 30, 0, 0, eet)},
			},
			loc: cairo,
		},
		{
			// Amman repeats Friday 00:00 to 01:00, EEST then EET, on
			// 2021-10-29, the LW day of October. go-quartz: 00:00 EET.
			fireCase: fireCase{
				name: "midnight on LW",
				cron: "0 0 0 LW 10 ?",
				from: time.Date(2021, 10, 1, 0, 0, 0, 0, eest),
				want: []time.Time{time.Date(2021, 10, 29, 0, 0, 0, 0, eest)},
			},
			loc: amman,
		},
		{
			// go-quartz finds no fire later on an LW day that is not the
			// last day of the month. The cron with day of month `*`: 00:15 EET.
			fireCase: fireCase{
				name: "every 5 minutes of hour 0 on LW from the first pass",
				cron: "0 */5 0 LW 10 ?",
				from: time.Date(2021, 10, 29, 0, 10, 0, 0, eest),
				want: []time.Time{time.Date(2021, 10, 29, 0, 15, 0, 0, eest)},
			},
			loc: amman,
		},
		{
			fireCase: fireCase{
				name: "every 5 minutes of hour 0 on LW from the second pass",
				cron: "0 */5 0 LW 10 ?",
				from: time.Date(2021, 10, 29, 0, 10, 0, 0, eet),
				want: []time.Time{time.Date(2021, 10, 29, 0, 15, 0, 0, eet)},
			},
			loc: amman,
		},
		{
			// Gaza repeated Friday 00:00 to 01:00, EEST then EET, on
			// 2004-10-01, the 1st of a month. The search goes on from the start
			// of that month, after a fire in its first pass. Before: 00:30 EEST
			// and again 00:30 EET.
			fireCase: fireCase{
				name: "00:30 on Fridays where midnight on the 1st repeats",
				cron: "0 30 0 ? * FRI",
				from: time.Date(2004, 9, 24, 0, 30, 0, 0, eest),
				want: []time.Time{time.Date(2004, 10, 1, 0, 30, 0, 0, eest), time.Date(2004, 10, 8, 0, 30, 0, 0, eet)},
			},
			loc: gaza,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, tc.loc), tc.fireCase)
		})
	}
}

// TestTriggerFiresAtADaylightSavingChangeLongAfterTheSearchStarts pins that
// the rules for a skipped or repeated hour hold for a fire near a change that
// is not the first one after the time searched from: go-quartz's fire there is
// in the wrong pass, or an hour early on a date the cron does not name, and the
// trigger fires it once, at the right wall time.
func TestTriggerFiresAtADaylightSavingChangeLongAfterTheSearchStarts(t *testing.T) {
	newYork := loadLocation(t, "America/New_York")
	losAngeles := loadLocation(t, "America/Los_Angeles")
	santiago := loadLocation(t, "America/Santiago")
	azores := loadLocation(t, "Atlantic/Azores")
	berlin := loadLocation(t, "Europe/Berlin")
	edt := time.FixedZone("EDT", -4*3600)
	pdt := time.FixedZone("PDT", -7*3600)
	clt := time.FixedZone("-04", -4*3600)
	clst := time.FixedZone("-03", -3*3600)
	azot := time.FixedZone("+00", 0)
	cest := time.FixedZone("CEST", 2*3600)
	cet := time.FixedZone("CET", 3600)
	tests := []struct {
		fireCase
		loc *time.Location
	}{
		{
			// New York skips 02:00 to 03:00 on the second Sunday of March.
			// go-quartz: 2027-03-14 01:30 EST, then 03:30 EDT.
			fireCase: fireCase{
				name: "02:30 on the second Sunday of March, chained over a fall-back change",
				cron: "0 30 2 ? 3 1#2",
				from: time.Date(2026, 3, 8, 3, 30, 0, 0, edt),
				want: []time.Time{time.Date(2027, 3, 14, 3, 30, 0, 0, edt), time.Date(2028, 3, 12, 3, 30, 0, 0, edt)},
			},
			loc: newYork,
		},
		{
			// go-quartz: 2026-03-08 01:30 EST.
			fireCase: fireCase{
				name: "02:30 on the second Sunday of March, chained from the year before",
				cron: "0 30 2 ? 3 1#2",
				from: time.Date(2025, 3, 9, 3, 30, 0, 0, edt),
				want: []time.Time{time.Date(2026, 3, 8, 3, 30, 0, 0, edt)},
			},
			loc: newYork,
		},
		{
			fireCase: fireCase{
				name:    "02:30 on a change day in a year, from before a fall-back change",
				cron:    "0 30 2 14 3 ? 2027",
				from:    time.Date(2026, 10, 1, 0, 0, 0, 0, edt),
				want:    []time.Time{time.Date(2027, 3, 14, 3, 30, 0, 0, edt)},
				expired: true,
			},
			loc: newYork,
		},
		{
			fireCase: fireCase{
				name: "02:30 on the second Sunday of March in Los Angeles",
				cron: "0 30 2 ? 3 1#2",
				from: time.Date(2026, 3, 8, 3, 30, 0, 0, pdt),
				want: []time.Time{time.Date(2027, 3, 14, 3, 30, 0, 0, pdt)},
			},
			loc: losAngeles,
		},
		{
			// Santiago skips Sunday 00:00 to 01:00 on the first Sunday of
			// September. go-quartz: Saturday 2026-09-05 23:00 -04, a date the
			// cron does not name, then Sunday 01:00 -03.
			fireCase: fireCase{
				name: "midnight on the first Sunday of September",
				cron: "0 0 0 ? 9 1#1",
				from: time.Date(2025, 9, 7, 1, 0, 0, 0, clst),
				want: []time.Time{time.Date(2026, 9, 6, 1, 0, 0, 0, clst), time.Date(2027, 9, 5, 1, 0, 0, 0, clst)},
			},
			loc: santiago,
		},
		{
			// Santiago repeats Saturday 23:00 to 24:00 on 2026-04-04. From the
			// end of the first pass, the next fire is the Saturday before the
			// September change, not 23:30 in the second pass.
			fireCase: fireCase{
				name: "23:30 on the first Saturday of April and September, from the first pass",
				cron: "0 30 23 ? 4,9 7#1",
				from: time.Date(2026, 4, 4, 23, 45, 0, 0, clst),
				want: []time.Time{time.Date(2026, 9, 5, 23, 30, 0, 0, clt)},
			},
			loc: santiago,
		},
		{
			// The Azores skip Sunday 00:00 to 01:00 on the last Sunday of
			// March. go-quartz: Saturday 2026-03-28 23:30 -01.
			fireCase: fireCase{
				name: "00:30 on the last Sunday of March",
				cron: "0 30 0 ? 3 1L",
				from: time.Date(2025, 3, 30, 1, 30, 0, 0, azot),
				want: []time.Time{time.Date(2026, 3, 29, 1, 30, 0, 0, azot)},
			},
			loc: azores,
		},
		{
			// Berlin repeats 02:00 to 03:00 on the last Sunday of October.
			// go-quartz: 2026-10-25 02:30 CET.
			fireCase: fireCase{
				name: "02:30 on the last Sunday of October, chained from the year before",
				cron: "0 30 2 ? 10 1L",
				from: time.Date(2025, 10, 26, 2, 30, 0, 0, cest),
				want: []time.Time{time.Date(2026, 10, 25, 2, 30, 0, 0, cest), time.Date(2027, 10, 31, 2, 30, 0, 0, cest)},
			},
			loc: berlin,
		},
		{
			// A fire at the first instant of the repeated hour: the search
			// in the fixed offset starts the instant before 02:00 CEST, so
			// it does not skip that fire. go-quartz: 02:00 CET.
			fireCase: fireCase{
				name: "02:00 on the last Sunday of October, chained from the year before",
				cron: "0 0 2 ? 10 1L",
				from: time.Date(2025, 10, 26, 4, 0, 0, 0, cet),
				want: []time.Time{time.Date(2026, 10, 25, 2, 0, 0, 0, cest), time.Date(2027, 10, 31, 2, 0, 0, 0, cest)},
			},
			loc: berlin,
		},
		{
			// go-quartz: 2012-10-28 02:30 CET.
			fireCase: fireCase{
				name: "02:30 on 28 October, from before the spring-forward change",
				cron: "0 30 2 28 10 ?",
				from: time.Date(2012, 1, 1, 0, 0, 0, 0, cet),
				want: []time.Time{time.Date(2012, 10, 28, 2, 30, 0, 0, cest), time.Date(2013, 10, 28, 2, 30, 0, 0, cet)},
			},
			loc: berlin,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkFires(t, builtTrigger(t, tc.cron, tc.loc), tc.fireCase)
		})
	}
}

// TestTriggerKeepsGoQuartzsFiresWhereItGetsLWAndHashRight pins that the
// trigger returns go-quartz's fires for the @-descriptors and for the L, W
// and # days it does not correct: L, dL, d#1 to d#4, and a W day with one fire
// on it. go-quartz gets nW and LW right in a cron with month `*` and no year
// field, so its fires there check the W days the trigger computes.
func TestTriggerKeepsGoQuartzsFiresWhereItGetsLWAndHashRight(t *testing.T) {
	for _, cron := range []string{"@monthly", "@weekly", "0 0 0 L * ?", "0 15 10 ? * 6L", "0 15 10 ? * 6#3", "0 0 12 LW * ?",
		"0 0 12 1W * ?", "0 0 12 2W * ?", "0 0 12 15W * ?", "0 0 12 29W * ?", "0 0 12 30W * ?", "0 0 12 31W * ?"} {
		t.Run(cron, func(t *testing.T) {
			raw, err := quartz.NewCronTriggerWithLoc(cron, time.UTC)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			tc := fireCase{from: utc(2026, 12, 7, 12, 0)}
			prev := tc.from.UnixNano()
			for range 6 {
				next, err := raw.NextFireTime(prev)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				tc.want = append(tc.want, time.Unix(0, next).UTC())
				prev = next
			}
			checkFires(t, builtTrigger(t, cron, time.UTC), tc)
		})
	}
}

// TestTriggerRefusesACronGoQuartzCannotParse pins that the trigger builder
// returns go-quartz's parse error and a nil trigger, not a nil *cronTrigger
// inside a non-nil quartz.Trigger.
func TestTriggerRefusesACronGoQuartzCannotParse(t *testing.T) {
	s, err := New(Cfg{Store: NewMemStore(), Enqueuer: &fakeEnqueuer{}, Logger: quietLogger(), Location: time.UTC})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	tr, err := s.newTrigger("not a cron")
	if !errors.Is(err, quartz.ErrCronParse) {
		t.Errorf("expected quartz.ErrCronParse, got %v", err)
	}
	if tr != nil {
		t.Errorf("expected a nil trigger, got %#v", tr)
	}
}

func TestTriggerDescriptionNamesTheCron(t *testing.T) {
	for _, expr := range []string{"0 0 0 31 * ?", "0 0 12 ? * 1#5", "0 0 * L * ?"} {
		if got := builtTrigger(t, expr, time.UTC).Description(); !strings.Contains(got, expr) {
			t.Errorf("expected the description to contain %q, got %q", expr, got)
		}
	}
}

// TestCreateWithTheBuiltTriggerRejectsAnExpiredCron pins that the trigger New
// builds reports an expired cron as go-quartz does, so Create still returns
// ErrCronExpired with quartz.ErrTriggerExpired in the chain.
func TestCreateWithTheBuiltTriggerRejectsAnExpiredCron(t *testing.T) {
	ctx := context.Background()
	st := NewMemStore()
	s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger(), Location: time.UTC})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = s.ShutDown(ctx) })

	_, err = s.Create(ctx, Schedule{TaskName: "scan", Cron: expiredCron, Enabled: true})
	if !errors.Is(err, ErrCronExpired) {
		t.Errorf("expected ErrCronExpired, got %v", err)
	}
	if !errors.Is(err, quartz.ErrTriggerExpired) {
		t.Errorf("expected quartz.ErrTriggerExpired in the chain, got %v", err)
	}
	if list, _ := st.List(ctx); len(list) != 0 {
		t.Errorf("expected nothing to be persisted, got %d schedules", len(list))
	}
}
