package schedule

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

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
	const expr = "0 0 0 31 * ?"
	if got := builtTrigger(t, expr, time.UTC).Description(); !strings.Contains(got, expr) {
		t.Errorf("expected the description to contain %q, got %q", expr, got)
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
