package schedule

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/reugn/go-quartz/quartz"
)

func TestNormalizeCron(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "5-field unix cron gains a seconds field", in: "0 2 * * *", want: "0 0 2 * * *"},
		{name: "surrounding whitespace is trimmed", in: "  30 4 * * 1  ", want: "0 30 4 * * 2"},
		{name: "6-field quartz cron is unchanged", in: "0 0 2 * * *", want: "0 0 2 * * *"},
		{name: "6-field with numeric day unchanged", in: "0 0 3 * * 1", want: "0 0 3 * * 1"},
		{name: "7-field cron with year is unchanged", in: "0 0 2 * * * 2026", want: "0 0 2 * * * 2026"},
		{name: "empty stays empty", in: "", want: ""},

		// Day-of-week translation from Unix (0-7) to Quartz (1-7)
		{name: "unix sunday 0 becomes quartz 1", in: "0 3 * * 0", want: "0 0 3 * * 1"},
		{name: "unix monday 1 becomes quartz 2", in: "0 3 * * 1", want: "0 0 3 * * 2"},
		{name: "unix saturday 6 becomes quartz 7", in: "0 3 * * 6", want: "0 0 3 * * 7"},
		{name: "unix sunday 7 becomes quartz 1", in: "0 3 * * 7", want: "0 0 3 * * 1"},

		// Lists
		{name: "day list is translated", in: "0 3 * * 1,3,5", want: "0 0 3 * * 2,4,6"},
		{name: "list with sunday 0", in: "0 3 * * 0,2,4", want: "0 0 3 * * 1,3,5"},

		// Ranges
		{name: "weekday range mon-fri", in: "0 3 * * 1-5", want: "0 0 3 * * 2-6"},
		{name: "range starting at sunday 0", in: "0 3 * * 0-3", want: "0 0 3 * * 1-4"},

		// Steps on ranges
		{name: "step on weekday range", in: "0 3 * * 1-5/2", want: "0 0 3 * * 2-6/2"},

		// Wildcards and steps on wildcards
		{name: "wildcard unchanged", in: "*/15 * * * *", want: "0 */15 * * * *"},
		{name: "step on wildcard day unchanged", in: "0 3 * * */2", want: "0 0 3 * * */2"},
		{name: "question mark unchanged", in: "0 3 * * ?", want: "0 0 3 * * ?"},

		// Named days
		{name: "uppercase name unchanged", in: "0 3 * * MON", want: "0 0 3 * * MON"},
		{name: "lowercase name unchanged", in: "0 3 * * sun", want: "0 0 3 * * sun"},
		{name: "name range unchanged", in: "0 3 * * MON-FRI", want: "0 0 3 * * MON-FRI"},
		{name: "name list unchanged", in: "0 3 * * Mon,Wed,Fri", want: "0 0 3 * * Mon,Wed,Fri"},

		// Mixed numeric and named days
		{name: "name then number translates number", in: "0 3 * * MON,6", want: "0 0 3 * * MON,7"},
		{name: "number then name translates number", in: "0 3 * * 6,MON", want: "0 0 3 * * 7,MON"},

		// Out-of-range values pass through untranslated (will be rejected by go-quartz)
		{name: "out-of-range 8 unchanged", in: "0 3 * * 8", want: "0 0 3 * * 8"},
		{name: "out-of-range 14 unchanged", in: "0 3 * * 14", want: "0 0 3 * * 14"},
		{name: "out-of-range 100 unchanged", in: "0 3 * * 100", want: "0 0 3 * * 100"},
		{name: "out-of-range bound left untranslated, in-range bound translated", in: "0 3 * * 0-8", want: "0 0 3 * * 1-8"},

		// A range from 7 to another day passes through untranslated (ValidateCron refuses it)
		{name: "range from 7 to a number unchanged", in: "0 3 * * 7-5", want: "0 0 3 * * 7-5"},
		{name: "range from 7 to a name unchanged", in: "0 3 * * 7-SAT", want: "0 0 3 * * 7-SAT"},
		{name: "stepped range from 07 unchanged", in: "0 3 * * 07-5/2", want: "0 0 3 * * 07-5/2"},
		{name: "range from 7 in a list unchanged, the rest translated", in: "0 3 * * 1,7-1", want: "0 0 3 * * 2,7-1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeCron(tc.in); got != tc.want {
				t.Errorf("NormalizeCron(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestNormalizeCronDayOfWeekFireDays checks the translated day-of-week field
// and the weekdays the resulting trigger really fires on.
func TestNormalizeCronDayOfWeekFireDays(t *testing.T) {
	const (
		sun = time.Sunday
		mon = time.Monday
		tue = time.Tuesday
		wed = time.Wednesday
		thu = time.Thursday
		fri = time.Friday
		sat = time.Saturday
	)
	everyDay := []time.Weekday{sun, mon, tue, wed, thu, fri, sat}

	tests := []struct {
		dow  string
		want string
		days []time.Weekday
	}{
		// Ranges that end in 7 or SUN.
		{dow: "0-7", want: "1-7", days: everyDay},
		{dow: "1-7", want: "2-7,1", days: everyDay},
		{dow: "5-7", want: "6-7,1", days: []time.Weekday{sun, fri, sat}},
		{dow: "MON-7", want: "MON-7,1", days: everyDay},
		{dow: "5-SUN", want: "6-7,1", days: []time.Weekday{sun, fri, sat}},
		{dow: "5-sun", want: "6-7,1", days: []time.Weekday{sun, fri, sat}},
		{dow: "SAT-SUN", want: "SAT-7,1", days: []time.Weekday{sun, sat}},
		{dow: "0-SUN", want: "1-7", days: everyDay},

		// Stepped ranges that end in 7: the step counts from the Unix start.
		{dow: "1-7/2", want: "2,4,6,1", days: []time.Weekday{sun, mon, wed, fri}},
		{dow: "0-7/3", want: "1,4,7", days: []time.Weekday{sun, wed, sat}},
		{dow: "0-7/1", want: "1,2,3,4,5,6,7", days: everyDay},
		{dow: "MON-7/2", want: "2,4,6,1", days: []time.Weekday{sun, mon, wed, fri}},

		// SUN at the start of a range that ends in a number that reads as 7
		// opens the week, as 0 does.
		{dow: "SUN-7", want: "1-7", days: everyDay},
		{dow: "sun-7", want: "1-7", days: everyDay},
		{dow: "SUN-07", want: "1-7", days: everyDay},
		{dow: "SUN-7/2", want: "1,3,5,7", days: []time.Weekday{sun, tue, thu, sat}},

		// Sunday spelled the same way at both ends, or 7 at the start, stays one day.
		{dow: "7-7", want: "1-1", days: []time.Weekday{sun}},
		{dow: "7-SUN", want: "1-SUN", days: []time.Weekday{sun}},
		{dow: "7-SUN/2", want: "1-SUN/2", days: []time.Weekday{sun}},
		{dow: "7-sun", want: "1-sun", days: []time.Weekday{sun}},
		{dow: "SUN-SUN", want: "SUN-SUN", days: []time.Weekday{sun}},
		{dow: "Sun-sun", want: "Sun-sun", days: []time.Weekday{sun}},
		{dow: "SUN-SUN/2", want: "SUN-SUN/2", days: []time.Weekday{sun}},
		{dow: "Sun-sun/2", want: "Sun-sun/2", days: []time.Weekday{sun}},
		{dow: "1,SUN-SUN", want: "2,SUN-SUN", days: []time.Weekday{sun, mon}},
		{dow: "SUN-3", want: "SUN-4", days: []time.Weekday{sun, mon, tue, wed}},

		// A leading zero does not hide Sunday: 07 is 7.
		{dow: "0-07", want: "1-7", days: everyDay},
		{dow: "1-07", want: "2-7,1", days: everyDay},
		{dow: "5-07/1", want: "6,7,1", days: []time.Weekday{sun, fri, sat}},
		{dow: "07-7", want: "1-1", days: []time.Weekday{sun}},

		// Forms that were already correct keep their stored string.
		{dow: "0", want: "1", days: []time.Weekday{sun}},
		{dow: "7", want: "1", days: []time.Weekday{sun}},
		{dow: "0,6", want: "1,7", days: []time.Weekday{sun, sat}},
		{dow: "1-5", want: "2-6", days: []time.Weekday{mon, tue, wed, thu, fri}},
		{dow: "*/2", want: "*/2", days: []time.Weekday{sun, tue, thu, sat}},
		{dow: "1-5/2", want: "2-6/2", days: []time.Weekday{mon, wed, fri}},
		{dow: "1/2", want: "2/2", days: []time.Weekday{mon, wed, fri}},
		{dow: "0/2", want: "1/2", days: []time.Weekday{sun, tue, thu, sat}},
		{dow: "SUN/2", want: "SUN/2", days: []time.Weekday{sun, tue, thu, sat}},

		// A step from 7 starts at the end of the week: Sunday only.
		{dow: "7/2", want: "1", days: []time.Weekday{sun}},
		{dow: "07/3", want: "1", days: []time.Weekday{sun}},
		{dow: "7/1", want: "1", days: []time.Weekday{sun}},
		{dow: "1,7/2", want: "2,1", days: []time.Weekday{sun, mon}},

		// A step applies to its own list element only.
		{dow: "1-3/2,5", want: "2-4/2,6", days: []time.Weekday{mon, wed, fri}},
	}
	for _, tc := range tests {
		t.Run(tc.dow, func(t *testing.T) {
			expr := NormalizeCron("0 3 * * " + tc.dow)
			if want := "0 0 3 * * " + tc.want; expr != want {
				t.Errorf("NormalizeCron(%q) = %q, want %q", "0 3 * * "+tc.dow, expr, want)
			}
			if got := fireDays(t, expr); !slices.Equal(got, tc.days) {
				t.Errorf("%q fires on %v, want %v", expr, got, tc.days)
			}
			if err := ValidateCron("0 3 * * " + tc.dow); err != nil {
				t.Errorf("ValidateCron(%q) = %v, want nil", "0 3 * * "+tc.dow, err)
			}
		})
	}
}

// fireDays returns the weekdays, Sunday first, that the Quartz cron expr
// fires on during the two weeks from Monday 2026-12-07.
func fireDays(t *testing.T, expr string) []time.Weekday {
	t.Helper()
	trigger, err := quartz.NewCronTriggerWithLoc(expr, time.UTC)
	if err != nil {
		t.Fatalf("NewCronTrigger(%q): %v", expr, err)
	}
	from := time.Date(2026, time.December, 7, 0, 0, 0, 0, time.UTC)
	until := from.AddDate(0, 0, 14).UnixNano()
	seen := make(map[time.Weekday]bool)
	for next := from.UnixNano(); ; {
		next, err = trigger.NextFireTime(next)
		if err != nil {
			t.Fatalf("NextFireTime for %q: %v", expr, err)
		}
		if next >= until {
			break
		}
		seen[time.Unix(0, next).UTC().Weekday()] = true
	}
	var days []time.Weekday
	for d := time.Sunday; d <= time.Saturday; d++ {
		if seen[d] {
			days = append(days, d)
		}
	}
	return days
}

func TestValidateCron(t *testing.T) {
	t.Run("accepts both cron widths", func(t *testing.T) {
		for _, expr := range []string{"0 2 * * *", "0 0 2 * * *", "*/15 * * * *", "0 */5 * * * *"} {
			if err := ValidateCron(expr); err != nil {
				t.Errorf("ValidateCron(%q) = %v, want nil", expr, err)
			}
		}
	})

	t.Run("accepts unix sunday 0", func(t *testing.T) {
		if err := ValidateCron("0 3 * * 0"); err != nil {
			t.Errorf("ValidateCron(%q) = %v, want nil", "0 3 * * 0", err)
		}
	})

	t.Run("rejects an empty expression", func(t *testing.T) {
		err := ValidateCron("   ")
		if err == nil {
			t.Fatal("expected an error for a blank expression")
		}
		if !strings.Contains(err.Error(), "required") {
			t.Errorf("expected the error to say the expression is required, got %v", err)
		}
	})

	t.Run("rejects nonsense and names the expression", func(t *testing.T) {
		for _, expr := range []string{"not a cron", "99 * * * *", "* *"} {
			err := ValidateCron(expr)
			if err == nil {
				t.Errorf("ValidateCron(%q) = nil, want an error", expr)
				continue
			}
			if !strings.Contains(err.Error(), expr) {
				t.Errorf("expected error to quote %q, got %v", expr, err)
			}
		}
	})

	t.Run("every refusal wraps ErrInvalidCron", func(t *testing.T) {
		for _, expr := range []string{"   ", "not a cron", "99 * * * *", "* *"} {
			if err := ValidateCron(expr); !errors.Is(err, ErrInvalidCron) {
				t.Errorf("ValidateCron(%q) = %v, want ErrInvalidCron", expr, err)
			}
		}
	})

	t.Run("rejects wrapping day-of-week ranges", func(t *testing.T) {
		for _, expr := range []string{"0 3 * * 5-2", "0 3 * * FRI-TUE"} {
			if err := ValidateCron(expr); err == nil {
				t.Errorf("ValidateCron(%q) = nil, want an error for a wrapping range", expr)
			}
		}
	})

	t.Run("rejects a range from 7 to another day", func(t *testing.T) {
		// 7 is Sunday at the end of the Unix week, so such a range wraps.
		for _, expr := range []string{
			"0 3 * * 7-0", "0 3 * * 7-1", "0 3 * * 7-5", "0 3 * * 7-5/2", "0 3 * * 7-SAT",
			"0 3 * * 7-sat/2", "0 3 * * 07-5", "0 3 * * 1,7-5",
		} {
			if err := ValidateCron(expr); !errors.Is(err, ErrInvalidCron) {
				t.Errorf("ValidateCron(%q) = %v, want ErrInvalidCron", expr, err)
			}
		}
	})

	t.Run("rejects a bad start or step on a range ending in 7", func(t *testing.T) {
		for _, expr := range []string{
			"0 3 * * 8-7", "0 3 * * 8-7/2", "0 3 * * XYZ-7/2", "0 3 * * 1-7/0", "0 3 * * 1-7/x",
			"0 3 * * 7/0", "0 3 * * 7/x", "0 3 * * 7/-1",
		} {
			if err := ValidateCron(expr); err == nil {
				t.Errorf("ValidateCron(%q) = nil, want an error", expr)
			}
		}
	})

	t.Run("rejects out-of-range day-of-week values", func(t *testing.T) {
		for _, expr := range []string{"0 3 * * 8", "0 3 * * 14", "0 3 * * 100", "0 3 * * 0-8"} {
			err := ValidateCron(expr)
			if err == nil {
				t.Errorf("ValidateCron(%q) = nil, want an error for out-of-range day", expr)
			}
		}
	})
}

// TestValidateCronNeedsOneOpenDayField pins that a cron setting both day
// fields is refused, in the 5-field form too. Unix cron fires when either day
// field matches; Quartz cannot express that, so one must be * or ?.
func TestValidateCronNeedsOneOpenDayField(t *testing.T) {
	for _, expr := range []string{"0 0 29 2 1", "0 0 1 * MON-FRI", "0 0 0 29 2 1"} {
		if err := ValidateCron(expr); !errors.Is(err, ErrInvalidCron) {
			t.Errorf("ValidateCron(%q) = %v, want ErrInvalidCron", expr, err)
		}
	}
	for _, expr := range []string{"0 0 29 2 *", "0 0 * 2 1", "0 0 29 2 ?", "0 0 0 ? 2 1"} {
		if err := ValidateCron(expr); err != nil {
			t.Errorf("ValidateCron(%q) = %v, want nil", expr, err)
		}
	}
}

// TestValidateCronRefusesOutOfRangeValues pins that a value outside its
// field's range is refused anywhere in the field. go-quartz refuses one written
// alone, but takes it in a list and then fires at another time.
func TestValidateCronRefusesOutOfRangeValues(t *testing.T) {
	const (
		second  = "the seconds field must name seconds from 0 to 59 only"
		minute  = "the minute field must name minutes from 0 to 59 only"
		hour    = "the hour field must name hours from 0 to 23 only"
		day     = "the day-of-month field must name days from 1 to 31 only"
		month   = "the month field must name months from 1 to 12 only"
		weekday = "the day-of-week field must name days from SUN to SAT only"
	)
	tests := []struct {
		name string
		expr string
		want string // the reason in the message; "" when go-quartz refuses it
	}{
		{name: "month 0", expr: "0 0 0 1 0,0 ?", want: month},
		{name: "month 0, unix", expr: "0 0 1 0,0 *", want: month},
		{name: "day of month 0", expr: "0 0 0 0,0 * ?", want: day},
		{name: "day of month 0, unix", expr: "0 0 0,0 * *", want: day},
		{name: "month 13", expr: "0 0 0 1 13,13 ?", want: month},
		{name: "month 13, unix", expr: "0 0 1 13,13 *", want: month},
		{name: "minute 60", expr: "0 0,60 0 * * ?", want: minute},
		{name: "minute 60, unix", expr: "0,60 0 * * *", want: minute},
		{name: "hour 25 and 26", expr: "0 0 25,26 * * ?", want: hour},
		{name: "hour 25 and 26, unix", expr: "0 25,26 * * *", want: hour},
		{name: "quartz day of week 0", expr: "0 0 0 ? * 0,1", want: weekday},
		{name: "quartz day of week 8", expr: "0 0 0 ? * 8,8", want: weekday},
		{name: "unix day of week 8 is not translated", expr: "0 0 * * 8,8", want: weekday},
		{name: "second 60", expr: "0,60 0 0 * * ?", want: second},
		{name: "a sign does not hide a value", expr: "0 0 0 1,+40 * ?", want: day},
		{name: "end of a range in a list", expr: "0 0 0 1,5-32 * ?"},
		{name: "start of a step in a list", expr: "0 0 0 1,0/5 * ?"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateCron(tc.expr)
			if !errors.Is(err, ErrInvalidCron) {
				t.Fatalf("ValidateCron(%q) = %v, want ErrInvalidCron", tc.expr, err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("expected the error to say %q, got %v", tc.want, err)
			}
		})
	}
}

// TestValidateCronYearField pins the year field's range, 1970 to MaxCronYear.
// go-quartz takes years up to 3940, but a fire time after 2262-04-11 wraps to
// a wrong one: 2263 fires in 1678. An open step and * fire correctly until
// then, so they stay accepted.
func TestValidateCronYearField(t *testing.T) {
	want := fmt.Sprintf("the year field must name years from 1970 to %d only", MaxCronYear)
	for _, year := range []string{"2263", "3940", "2260-2263", "2261,2262", "2262/2"} {
		expr := "0 0 0 1 1 ? " + year
		err := ValidateCron(expr)
		if !errors.Is(err, ErrInvalidCron) {
			t.Errorf("ValidateCron(%q) = %v, want ErrInvalidCron", expr, err)
			continue
		}
		if !strings.Contains(err.Error(), want) {
			t.Errorf("expected the error to say %q, got %v", want, err)
		}
	}
	for _, year := range []string{"2261", "2027-2261", "*", "2027/2", "2027/300"} {
		expr := "0 0 0 1 1 ? " + year
		if err := ValidateCron(expr); err != nil {
			t.Errorf("ValidateCron(%q) = %v, want nil", expr, err)
		}
	}
}

// TestValidateCronDatesExist pins that a cron must name a date that exists.
// go-quartz takes 30 February or 31 April and fires on a day of the next month
// instead. 29 February exists only in a leap year, so a year field must take
// one.
func TestValidateCronDatesExist(t *testing.T) {
	const (
		never   = "never fires: no month it names has a day of the month it names"
		leapDay = "never fires: it names no date but 29 February"
	)
	refused := []struct {
		expr string
		want string
	}{
		{expr: "0 0 0 30 2 ?", want: never},
		{expr: "0 0 30 2 *", want: never},
		{expr: "0 0 0 31 2 ?", want: never},
		{expr: "0 0 31 2 *", want: never},
		{expr: "0 0 0 31 4 ?", want: never},
		{expr: "0 0 31 4 *", want: never},
		{expr: "0 0 0 31 6 ?", want: never},
		{expr: "0 0 0 31 9 ?", want: never},
		{expr: "0 0 0 31 11 ?", want: never},
		{expr: "0 0 0 31 APR,jun ?", want: never},
		{expr: "0 0 0 30,31 2 ?", want: never},
		{expr: "0 0 0 31 4 ? 2028", want: never},
		{expr: "0 0 0 29 2 ? 2027", want: leapDay},
		{expr: "0 0 0 29 2 ? 2029-2031", want: leapDay},
		{expr: "0 0 0 29,30 2 ? 2027", want: leapDay},
		// L-n is n days before the last day: a month of n days or fewer has none.
		{expr: "0 0 0 L-31 * ?", want: "never fires: no month it names has more than 31 days, as L-31 needs"},
		{expr: "0 0 L-31 * *", want: "never fires: no month it names has more than 31 days, as L-31 needs"},
		{expr: "0 0 0 L-30 2 ?", want: "never fires: no month it names has more than 30 days, as L-30 needs"},
		{expr: "0 0 0 L-30 2,4,JUN ?", want: "never fires: no month it names has more than 30 days, as L-30 needs"},
		{expr: "0 0 0 L-29 2 ?", want: "never fires: no month it names has more than 29 days, as L-29 needs"},
		{expr: "0 0 0 L-28 2 ? 2027", want: "never fires: no month it names has more than 28 days, as L-28 needs"},
		{expr: "0 0 0 L-28 2 ? 2029-2031", want: "never fires: no month it names has more than 28 days, as L-28 needs"},
	}
	for _, tc := range refused {
		err := ValidateCron(tc.expr)
		if !errors.Is(err, ErrInvalidCron) {
			t.Errorf("ValidateCron(%q) = %v, want ErrInvalidCron", tc.expr, err)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("expected the error to say %q, got %v", tc.want, err)
		}
	}
	for _, expr := range []string{
		"0 0 0 29 2 ?", "0 0 29 2 *", // a leap year comes
		"0 0 0 29 2 ? 2028", "0 0 0 29 2 ? 2027-2029", "0 0 0 29 2 ? *", "0 0 0 29 2 ? 2027/1",
		"0 0 0 30 1,2 ?", "0 0 30 1,2 *", // 30 January exists
		"0 0 0 31 4,5 ?",
		"0 0 0 1-31 2 ?",
		"0 0 0 L 2 ?", "0 0 0 LW 2 ?", "0 0 0 ? 2 MON", "0 0 * 2 *",
		"0 0 0 L-30 * ?", "0 0 0 L-30 1 ?", "0 0 0 L-30 2,3 ?", "0 0 L-30 * *",
		"0 0 0 L-28 2 ?", "0 0 0 L-28 2 ? 2028", "0 0 0 L-28 2 ? 2027-2029", "0 0 0 L-27 2 ? 2027",
		"0 0 0 L-1 2 ?",
	} {
		if err := ValidateCron(expr); err != nil {
			t.Errorf("ValidateCron(%q) = %v, want nil", expr, err)
		}
	}
}

// TestValidateCronNeedsAFifthWeekday pins that a d#5 cron with a year field
// must name a month that has a fifth d. go-quartz searches the months the year
// field names for one forever, recursing until the stack overflows, which
// crashes the process.
func TestValidateCronNeedsAFifthWeekday(t *testing.T) {
	refused := []struct {
		expr string
		want string
	}{
		{expr: "0 0 1 ? 2 7#5 2025,2036,2037", want: "never fires: no month it names has a fifth Saturday"},
		{expr: "0 0 0 ? 4 2#5 2027", want: "never fires: no month it names has a fifth Monday"},
		{expr: "0 0 1 ? 2 SAT#5 2027-2030", want: "never fires: no month it names has a fifth Saturday"},
		{expr: "0 0 1 ? 2 sat#05 2027-2030", want: "never fires: no month it names has a fifth Saturday"},
	}
	for _, tc := range refused {
		err := ValidateCron(tc.expr)
		if !errors.Is(err, ErrInvalidCron) {
			t.Errorf("ValidateCron(%q) = %v, want ErrInvalidCron", tc.expr, err)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("expected the error to say %q, got %v", tc.want, err)
		}
	}
	for _, expr := range []string{
		"0 0 1 ? 2 7#5",      // without a year field, a February with five Saturdays comes
		"0 0 1 ? 2 7#5 *",    // so it does with every year
		"0 0 1 ? 2 7#5 2048", // 1 February 2048 is a Saturday
		"0 0 0 ? 4 5#5 2027", // April 2027 has five Thursdays
		"0 0 1 ? 2 7#4 2027",
		"0 0 1 ? 2 7L 2027",
	} {
		if err := ValidateCron(expr); err != nil {
			t.Errorf("ValidateCron(%q) = %v, want nil", expr, err)
		}
	}
}

// TestDatesExistLeavesRangesToFieldsInRange pins that the date check refuses
// only a date that never exists: a field it cannot read is fieldsInRange's to
// refuse, so the date check lets it through.
func TestDatesExistLeavesRangesToFieldsInRange(t *testing.T) {
	for _, fields := range [][]string{
		{"0", "0", "0", "32", "2", "?"},
		{"0", "0", "0", "31", "13", "?"},
		{"0", "0", "0", "29", "2", "?", "2263"},
		{"0", "0", "0", "L-30", "13", "?"},
	} {
		if reason := datesExist(fields); reason != "" {
			t.Errorf("datesExist(%q) = %q, want \"\"", fields, reason)
		}
	}
}

// TestValidateCronAcceptsValuesInRange pins forms the range check must not
// refuse.
func TestValidateCronAcceptsValuesInRange(t *testing.T) {
	for _, expr := range []string{
		"0 0 * * 0,1",    // unix Sunday and Monday
		"0 0 * * 1-7",    // unix Monday to Sunday
		"0 0 * * 5-7",    // unix Friday to Sunday
		"0 0 0 +5 * ?",   // quartz reads +5 as 5
		"0,30 * * * * *", // a list in the seconds field
		"*/15 * * * *",
		"0 0 0 1-31/2 1-12 ?",
		"@daily", "@weekly", "@monthly", "@yearly", "@hourly",
		"0 15 10 L * ?", "0 15 10 L-2 * ?", "0 0 12 LW * ?", "0 0 12 15W * ?",
		"0 15 10 ? * 6L", "0 15 10 ? * 6#3",
		"0 0 0 1 JAN,dec ?", "0 0 0 ? * mon-FRI", "0 0 0 ? JUL SUN,sat",
		"0 0 0\t1 * ?", "0  0  0 1 * ?",
	} {
		if err := ValidateCron(expr); err != nil {
			t.Errorf("ValidateCron(%q) = %v, want nil", expr, err)
		}
	}
}

func TestNormalizeCronIsIdempotent(t *testing.T) {
	tests := []string{
		"0 2 * * *",
		"0 3 * * 0",
		"0 3 * * 1",
		"0 3 * * 6",
		"0 3 * * 7",
		"0 3 * * 1,3,5",
		"0 3 * * 0,2,4",
		"0 3 * * 1-5",
		"0 3 * * 0-3",
		"0 3 * * 1-5/2",
		"*/15 * * * *",
		"0 3 * * */2",
		"0 3 * * ?",
		"0 3 * * MON",
		"0 3 * * sun",
		"0 3 * * MON-FRI",
		"0 3 * * Mon,Wed,Fri",
		"0 3 * * MON,6",
		"0 3 * * 6,MON",
		"0 3 * * 7/2",
		"0 0 2 * * *",
		"0 0 3 * * 1",
	}
	for _, expr := range tests {
		t.Run(expr, func(t *testing.T) {
			first := NormalizeCron(expr)
			second := NormalizeCron(first)
			if first != second {
				t.Errorf("NormalizeCron is not idempotent for %q: first=%q, second=%q", expr, first, second)
			}
		})
	}
}
