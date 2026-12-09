package schedule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/reugn/go-quartz/quartz"
)

// newTestScheduler returns a started Scheduler over a MemStore, plus the store
// and the fake enqueuer, and registers cleanup. Triggers are replaced with a
// SimpleTrigger so tests never wait for cron's one-second granularity. The
// interval is long enough that nothing fires unless a test wants it to.
func newTestScheduler(t *testing.T) (*Scheduler, *MemStore, *fakeEnqueuer) {
	t.Helper()
	return newTestSchedulerInterval(t, time.Hour)
}

func newTestSchedulerInterval(t *testing.T, every time.Duration) (*Scheduler, *MemStore, *fakeEnqueuer) {
	t.Helper()
	st := NewMemStore()
	enq := &fakeEnqueuer{}
	s, err := New(Cfg{Store: st, Enqueuer: enq, Logger: quietLogger()})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s.newTrigger = func(_ string) (quartz.Trigger, error) {
		return quartz.NewSimpleTrigger(every), nil
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.ShutDown(ctx)
	})
	return s, st, enq
}

// expiredCron parses, but its year field holds only past years, so it never
// fires again.
const expiredCron = "0 0 0 1 1 ? 2020"

// cronAwareTrigger is a trigger builder for tests that need the cron to matter.
// It builds the real cron trigger, so a bad or expired expression fails exactly
// as in production, and swaps a live one for a SimpleTrigger firing every
// interval, so tests need not wait for cron's one-second granularity.
func cronAwareTrigger(every time.Duration) func(expr string) (quartz.Trigger, error) {
	return func(expr string) (quartz.Trigger, error) {
		cron, err := quartz.NewCronTriggerWithLoc(expr, time.UTC)
		if err != nil {
			return nil, err
		}
		if _, err := cron.NextFireTime(time.Now().UnixNano()); err != nil {
			return cron, nil
		}
		return quartz.NewSimpleTrigger(every), nil
	}
}

// jobKeys returns the string keys of every job currently registered.
func jobKeys(t *testing.T, s *Scheduler) []string {
	t.Helper()
	keys, err := s.qs.GetJobKeys()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k.String())
	}
	return out
}

func hasJob(t *testing.T, s *Scheduler, id uuid.UUID) bool {
	t.Helper()
	for _, k := range jobKeys(t, s) {
		if k == jobKey(id).String() {
			return true
		}
	}
	return false
}

func TestNew(t *testing.T) {
	t.Run("requires a store", func(t *testing.T) {
		if _, err := New(Cfg{Enqueuer: &fakeEnqueuer{}}); err == nil {
			t.Error("expected an error when Store is nil")
		}
	})
	t.Run("requires an enqueuer", func(t *testing.T) {
		if _, err := New(Cfg{Store: NewMemStore()}); err == nil {
			t.Error("expected an error when Enqueuer is nil")
		}
	})
	t.Run("defaults the logger and location", func(t *testing.T) {
		s, err := New(Cfg{Store: NewMemStore(), Enqueuer: &fakeEnqueuer{}})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if s.log == nil {
			t.Error("expected a default logger")
		}
		if s.newTrigger == nil {
			t.Error("expected a default trigger builder")
		}
	})
}

// TestLocationIsHonoured exercises the real (non-substituted) trigger builder,
// so it is the one test that proves Cfg.Location reaches go-quartz.
func TestLocationIsHonoured(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		name     string
		loc      *time.Location
		wantHour int // hour of NextFireAt expressed in UTC
	}{
		{name: "utc", loc: time.UTC, wantHour: 2},
		{name: "five hours east", loc: time.FixedZone("east", 5*60*60), wantHour: 21},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := NewMemStore()
			s, err := New(Cfg{
				Store:    st,
				Enqueuer: &fakeEnqueuer{},
				Logger:   quietLogger(),
				Location: tc.loc,
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := s.Start(ctx); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			t.Cleanup(func() { _ = s.ShutDown(ctx) })

			// 02:00 every day, in the configured zone. Written straight to the
			// store and loaded with Reload, since Create arrives in Task 5.
			sch := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 2 * * *", Enabled: true, CreatedAt: time.Unix(1, 0)}
			if err := st.Save(ctx, sch); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := s.Reload(ctx); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got, err := s.Get(ctx, sch.ID)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.NextFireAt == nil {
				t.Fatal("expected a next fire time")
			}
			if h := got.NextFireAt.UTC().Hour(); h != tc.wantHour {
				t.Errorf("expected the next fire at %02d:00 UTC, got %v", tc.wantHour, got.NextFireAt.UTC())
			}
		})
	}
}

// TestUnixSundayTranslationFiresOnSunday proves that the Unix form "0 3 * * 0"
// (Sunday in Unix cron) translates to Quartz and fires on Sunday, not Saturday.
func TestUnixSundayTranslationFiresOnSunday(t *testing.T) {
	ctx := context.Background()
	st := NewMemStore()
	s, err := New(Cfg{
		Store:    st,
		Enqueuer: &fakeEnqueuer{},
		Logger:   quietLogger(),
		Location: time.UTC,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = s.ShutDown(ctx) })

	sch := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 3 * * 0", Enabled: true, CreatedAt: time.Unix(1, 0)}
	if err := st.Save(ctx, sch); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.Reload(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got, err := s.Get(ctx, sch.ID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.NextFireAt == nil {
		t.Fatal("expected a next fire time")
	}
	if got.NextFireAt.UTC().Weekday() != time.Sunday {
		t.Errorf("expected next fire on Sunday, got %v", got.NextFireAt.UTC().Weekday())
	}
}

func TestStart(t *testing.T) {
	ctx := context.Background()

	t.Run("loads enabled schedules and skips disabled ones", func(t *testing.T) {
		st := NewMemStore()
		on := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 2 * * *", Enabled: true, CreatedAt: time.Unix(1, 0)}
		off := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 3 * * *", Enabled: false, CreatedAt: time.Unix(2, 0)}
		_ = st.Save(ctx, on)
		_ = st.Save(ctx, off)

		s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := s.Start(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Cleanup(func() { _ = s.ShutDown(ctx) })

		if !hasJob(t, s, on.ID) {
			t.Error("expected the enabled schedule to be registered")
		}
		if hasJob(t, s, off.ID) {
			t.Error("expected the disabled schedule not to be registered")
		}
	})

	t.Run("fails when the store cannot be read", func(t *testing.T) {
		wantErr := errors.New("db down")
		s, err := New(Cfg{Store: &failingStore{listErr: wantErr}, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Cleanup(func() { _ = s.ShutDown(ctx) })
		if err := s.Start(ctx); !errors.Is(err, wantErr) {
			t.Errorf("expected the store error, got %v", err)
		}
	})

	t.Run("skips rows whose cron no longer parses", func(t *testing.T) {
		st := NewMemStore()
		good := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 2 * * *", Enabled: true, CreatedAt: time.Unix(1, 0)}
		bad := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "not a cron", Enabled: true, CreatedAt: time.Unix(2, 0)}
		_ = st.Save(ctx, good)
		_ = st.Save(ctx, bad)

		s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := s.Start(ctx); err != nil {
			t.Fatalf("expected a bad row to be skipped, not to fail Start: %v", err)
		}
		t.Cleanup(func() { _ = s.ShutDown(ctx) })

		if !hasJob(t, s, good.ID) {
			t.Error("expected the valid schedule to be registered")
		}
		if hasJob(t, s, bad.ID) {
			t.Error("expected the invalid schedule to be skipped")
		}
	})

	t.Run("is idempotent", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		if err := s.Start(ctx); err != nil {
			t.Errorf("expected a second Start to be a no-op, got %v", err)
		}
	})
}

// TestStartSkipsSchedulesItCannotRegister pins what happens to an enabled
// schedule whose cron never fires again, or is invalid. Create refuses both, so
// one reaches the store only by a direct write: stored before its last date
// passed, by an older version, or restored from a backup. Start must skip it
// with a log line that says why, and run the others.
func TestStartSkipsSchedulesItCannotRegister(t *testing.T) {
	tests := []struct {
		name    string
		cron    string
		wantMsg string
	}{
		{name: "expired cron", cron: expiredCron, wantMsg: "skipping schedule: cron never fires again"},
		// Not month 0: quartz expires it at once, which would hide whether the
		// range check ran. Without the check, month 13 fires every 1 January.
		{name: "cron with a value out of range", cron: "0 0 0 1 13,13 ?", wantMsg: "skipping schedule: cron is invalid"},
		// Without the date check, 30 February fires on 1 or 2 March.
		{name: "cron with a date that never exists", cron: "0 0 0 30 2 ?", wantMsg: "skipping schedule: cron is invalid"},
		// Without the check, L-31 fires on a wrong day every month.
		{name: "cron with an L-n day no month has", cron: "0 0 0 L-31 * ?", wantMsg: "skipping schedule: cron is invalid"},
		// A 5-field row, written by SQL: without the check, 7-SAT fires every day.
		{name: "5-field cron with a range from 7 to another day", cron: "0 3 * * 7-SAT", wantMsg: "skipping schedule: cron is invalid"},
		// Without the check, go-quartz recurses until the stack overflows.
		{name: "cron with no month that has a fifth Saturday", cron: "0 0 1 ? 2 7#5 2025,2036,2037", wantMsg: "skipping schedule: cron is invalid"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st := NewMemStore()
			bad := Schedule{ID: uuid.New(), TaskName: "old", Cron: tc.cron, Enabled: true, CreatedAt: time.Unix(1, 0)}
			valid := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 2 * * *", Enabled: true, CreatedAt: time.Unix(2, 0)}
			if err := st.Save(ctx, bad); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := st.Save(ctx, valid); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			log, buf := captureLogger()
			enq := &fakeEnqueuer{}
			s, err := New(Cfg{Store: st, Enqueuer: enq, Logger: log})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			s.newTrigger = cronAwareTrigger(10 * time.Millisecond)
			if err := s.Start(ctx); err != nil {
				t.Fatalf("expected the bad row to be skipped, not to fail Start: %v", err)
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = s.ShutDown(ctx)
			})

			for _, c := range waitForCalls(t, enq, 1) {
				if c.name != valid.TaskName {
					t.Errorf("expected only %q to fire, got %q", valid.TaskName, c.name)
				}
			}
			if !strings.Contains(buf.String(), `level=WARN msg="`+tc.wantMsg+`" component=tempo/schedule scheduleId=`+bad.ID.String()) {
				t.Errorf("expected the bad schedule to be logged with %q, got:\n%s", tc.wantMsg, buf.String())
			}
			got, err := s.Get(ctx, bad.ID)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !got.Enabled || got.NextFireAt != nil {
				t.Errorf("expected the store untouched and no next fire, got Enabled=%v NextFireAt=%v", got.Enabled, got.NextFireAt)
			}
		})
	}
}

// TestStartFailureIsCleanAndRetryable pins what a failed Start leaves behind. A
// scheduler left "started" with quartz running and zero jobs is the exact state
// to avoid: every write method passes its guard, and a caller who retries Start
// gets nil without anything being loaded.
func TestStartFailureIsCleanAndRetryable(t *testing.T) {
	ctx := context.Background()
	wantErr := errors.New("db down")
	st := &flakyStore{MemStore: NewMemStore(), listErr: wantErr}
	sch := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 2 * * *", Enabled: true, CreatedAt: time.Unix(1, 0)}
	if err := st.Save(ctx, sch); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = s.ShutDown(ctx) })

	if err := s.Start(ctx); !errors.Is(err, wantErr) {
		t.Fatalf("expected the store error, got %v", err)
	}

	// Every write must refuse, rather than run against a scheduler holding no jobs.
	if _, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *"}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Create: expected ErrNotStarted after a failed Start, got %v", err)
	}
	if _, err := s.Update(ctx, sch); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Update: expected ErrNotStarted after a failed Start, got %v", err)
	}
	if _, err := s.SetEnabled(ctx, sch.ID, false); !errors.Is(err, ErrNotStarted) {
		t.Errorf("SetEnabled: expected ErrNotStarted after a failed Start, got %v", err)
	}
	if err := s.Delete(ctx, sch.ID); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Delete: expected ErrNotStarted after a failed Start, got %v", err)
	}

	// And the retry is a real retry, not a no-op that reports nil.
	st.heal()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("expected the retried Start to succeed, got %v", err)
	}
	if !hasJob(t, s, sch.ID) {
		t.Error("expected the retried Start to load the stored schedule")
	}
}

func TestReload(t *testing.T) {
	ctx := context.Background()

	t.Run("picks up out-of-band writes and removals", func(t *testing.T) {
		s, st, _ := newTestScheduler(t)
		added := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 2 * * *", Enabled: true, CreatedAt: time.Unix(1, 0)}
		_ = st.Save(ctx, added)

		if hasJob(t, s, added.ID) {
			t.Fatal("a direct store write should not register a job on its own")
		}
		if err := s.Reload(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !hasJob(t, s, added.ID) {
			t.Error("expected Reload to register the new schedule")
		}

		_ = st.Delete(ctx, added.ID)
		if err := s.Reload(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if hasJob(t, s, added.ID) {
			t.Error("expected Reload to drop the removed schedule")
		}
	})

	t.Run("returns the store error", func(t *testing.T) {
		wantErr := errors.New("db down")
		s, err := New(Cfg{Store: &failingStore{listErr: wantErr}, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := s.Reload(ctx); !errors.Is(err, wantErr) {
			t.Errorf("expected the store error, got %v", err)
		}
	})
}

// TestReloadLogsWhyAScheduleIsSkipped pins that each reason a row is skipped
// gets its own message, so an operator can tell a broken cron from an expired
// one.
func TestReloadLogsWhyAScheduleIsSkipped(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name       string
		cron       string
		newTrigger func(expr string) (quartz.Trigger, error)
		wantMsg    string
		// notInvalid marks a failure that is not an invalid cron: its error
		// must neither wrap ErrInvalidCron nor read like one.
		notInvalid bool
	}{
		{
			name:       "expired cron",
			cron:       expiredCron,
			newTrigger: cronAwareTrigger(time.Hour),
			wantMsg:    "skipping schedule: cron never fires again",
		},
		{
			name:       "cron that does not parse",
			cron:       "not a cron",
			newTrigger: cronAwareTrigger(time.Hour),
			wantMsg:    "skipping schedule: cron is invalid",
		},
		{
			name:       "cron with a value out of range",
			cron:       "0 0 0 1 13,13 ?",
			newTrigger: cronAwareTrigger(time.Hour),
			wantMsg:    "skipping schedule: cron is invalid",
		},
		{
			name:       "cron with a date that never exists",
			cron:       "0 0 0 31 4 ?",
			newTrigger: cronAwareTrigger(time.Hour),
			wantMsg:    "skipping schedule: cron is invalid",
		},
		{
			name: "trigger builder that cannot parse the cron",
			cron: "0 0 2 * * *",
			newTrigger: func(string) (quartz.Trigger, error) {
				return nil, fmt.Errorf("%w: boom", quartz.ErrCronParse)
			},
			wantMsg: "skipping schedule: cron is invalid",
		},
		{
			name: "any other failure",
			cron: "0 0 2 * * *",
			newTrigger: func(string) (quartz.Trigger, error) {
				return nil, errors.New("trigger boom")
			},
			wantMsg:    "skipping schedule",
			notInvalid: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := NewMemStore()
			sch := Schedule{ID: uuid.New(), TaskName: "scan", Cron: tc.cron, Enabled: true, CreatedAt: time.Unix(1, 0)}
			if err := st.Save(ctx, sch); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			log, buf := captureLogger()
			s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: log})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			s.newTrigger = tc.newTrigger
			if err := s.Reload(ctx); err != nil {
				t.Fatalf("expected the row to be skipped, not to fail Reload: %v", err)
			}
			want := `level=WARN msg="` + tc.wantMsg + `" component=tempo/schedule scheduleId=` + sch.ID.String()
			if !strings.Contains(buf.String(), want) {
				t.Errorf("expected a line containing\n%s\ngot:\n%s", want, buf.String())
			}
			if tc.notInvalid {
				s.mu.Lock()
				err := s.scheduleLocked(sch)
				s.mu.Unlock()
				if err == nil {
					t.Fatal("expected the registration to fail")
				}
				if errors.Is(err, ErrInvalidCron) {
					t.Errorf("expected an error that does not wrap ErrInvalidCron, got %v", err)
				}
				if strings.Contains(err.Error(), "invalid cron") {
					t.Errorf("expected a message that does not read as an invalid cron, got %q", err)
				}
			}
		})
	}
}

func TestReadsReportNextFireAt(t *testing.T) {
	ctx := context.Background()
	s, st, _ := newTestScheduler(t)

	on := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 2 * * *", Params: json.RawMessage(`{"full":true}`), Enabled: true, CreatedAt: time.Unix(1, 0)}
	off := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 0 3 * * *", Enabled: false, CreatedAt: time.Unix(2, 0)}
	_ = st.Save(ctx, on)
	_ = st.Save(ctx, off)
	if err := s.Reload(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	t.Run("list includes disabled schedules with a nil NextFireAt", func(t *testing.T) {
		list, err := s.List(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(list) != 2 {
			t.Fatalf("expected 2 schedules, got %d", len(list))
		}
		if list[0].ID != on.ID || list[1].ID != off.ID {
			t.Fatalf("expected store order to be preserved, got %v then %v", list[0].ID, list[1].ID)
		}
		if list[0].NextFireAt == nil {
			t.Error("expected the enabled schedule to report a next fire time")
		}
		if list[1].NextFireAt != nil {
			t.Error("expected the disabled schedule to report no next fire time")
		}
		if string(list[0].Params) != `{"full":true}` {
			t.Errorf("expected params to survive the read, got %s", list[0].Params)
		}
	})

	t.Run("get returns one schedule", func(t *testing.T) {
		got, err := s.Get(ctx, on.ID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.ID != on.ID {
			t.Errorf("expected schedule %v, got %v", on.ID, got.ID)
		}
		if got.NextFireAt == nil {
			t.Error("expected a next fire time")
		}
	})

	t.Run("get reports a missing schedule", func(t *testing.T) {
		if _, err := s.Get(ctx, uuid.New()); !errors.Is(err, ErrScheduleNotFound) {
			t.Errorf("expected ErrScheduleNotFound, got %v", err)
		}
	})
}

// TestScheduleInfoJSONOmitsAnAbsentNextFireAt pins that the omitempty tag on
// NextFireAt is real. As a time.Time it was a no-op — a disabled schedule
// marshalled as "next_fire_at":"0001-01-01T00:00:00Z", which a frontend renders
// as a bogus year-1 date.
func TestScheduleInfoJSONOmitsAnAbsentNextFireAt(t *testing.T) {
	ctx := context.Background()
	s, _, _ := newTestScheduler(t)

	on, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	off, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 3 * * *", Enabled: false})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	enabledJSON, err := json.Marshal(on)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(string(enabledJSON), `"next_fire_at":`) {
		t.Errorf("expected an enabled schedule to carry next_fire_at: %s", enabledJSON)
	}

	disabledJSON, err := json.Marshal(off)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(string(disabledJSON), "next_fire_at") {
		t.Errorf("expected next_fire_at to be omitted for a disabled schedule: %s", disabledJSON)
	}
	if strings.Contains(string(disabledJSON), "0001-01-01") {
		t.Errorf("expected no year-1 date in the JSON: %s", disabledJSON)
	}
}

func TestShutDown(t *testing.T) {
	t.Run("wait returns once shut down", func(t *testing.T) {
		st := NewMemStore()
		s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		ctx := context.Background()
		if err := s.Start(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := s.ShutDown(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		done := make(chan struct{})
		go func() { s.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Wait did not return after ShutDown")
		}
	})

	t.Run("is safe to call twice", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		ctx := context.Background()
		if err := s.ShutDown(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := s.ShutDown(ctx); err != nil {
			t.Errorf("expected a second ShutDown to be a no-op, got %v", err)
		}
	})
}

// failingStore is a Store whose List always fails, to test how the Scheduler
// reacts to a store that is down. Only List is exercised; the other methods
// exist to satisfy the interface.
type failingStore struct{ listErr error }

func (f *failingStore) List(context.Context) ([]Schedule, error) {
	return nil, f.listErr
}

func (f *failingStore) Get(context.Context, uuid.UUID) (Schedule, error) {
	return Schedule{}, ErrScheduleNotFound
}

func (f *failingStore) Save(context.Context, Schedule) error {
	return nil
}

func (f *failingStore) Delete(context.Context, uuid.UUID) error {
	return ErrScheduleNotFound
}

// flakyStore is a MemStore whose List fails until heal is called, so a test can
// watch a failed Start be retried against a store that has come back.
type flakyStore struct {
	*MemStore
	mu      sync.Mutex
	listErr error
}

func (f *flakyStore) List(ctx context.Context) ([]Schedule, error) {
	f.mu.Lock()
	err := f.listErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return f.MemStore.List(ctx)
}

func (f *flakyStore) heal() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listErr = nil
}

// storeWithFailingDelete wraps a MemStore but makes Delete fail with a custom error.
type storeWithFailingDelete struct {
	*MemStore
	deleteErr error
}

func (s *storeWithFailingDelete) Delete(context.Context, uuid.UUID) error {
	return s.deleteErr
}

func TestCreate(t *testing.T) {
	ctx := context.Background()

	t.Run("persists and registers in one call", func(t *testing.T) {
		s, st, _ := newTestScheduler(t)
		got, err := s.Create(ctx, Schedule{
			TaskName: "scan",
			Cron:     "0 2 * * *",
			Params:   json.RawMessage(`{"full":true}`),
			Enabled:  true,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.ID == uuid.Nil {
			t.Error("expected an id to be generated")
		}
		if got.Cron != "0 0 2 * * *" {
			t.Errorf("expected the cron to be normalized, got %q", got.Cron)
		}
		if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
			t.Error("expected timestamps to be set")
		}
		if got.NextFireAt == nil {
			t.Error("expected a next fire time for an enabled schedule")
		}
		if !hasJob(t, s, got.ID) {
			t.Error("expected the job to be registered")
		}
		stored, err := st.Get(ctx, got.ID)
		if err != nil {
			t.Fatalf("expected the schedule to be persisted: %v", err)
		}
		if string(stored.Params) != `{"full":true}` {
			t.Errorf("expected params to be persisted, got %s", stored.Params)
		}
	})

	t.Run("honours a caller-supplied id so a restore can keep it", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		id := uuid.New()
		got, err := s.Create(ctx, Schedule{ID: id, TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.ID != id {
			t.Errorf("expected id %v, got %v", id, got.ID)
		}
	})

	t.Run("a disabled schedule is persisted but not registered", func(t *testing.T) {
		s, st, _ := newTestScheduler(t)
		got, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: false})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if hasJob(t, s, got.ID) {
			t.Error("expected no job for a disabled schedule")
		}
		if got.NextFireAt != nil {
			t.Error("expected no next fire time")
		}
		if _, err := st.Get(ctx, got.ID); err != nil {
			t.Errorf("expected the schedule to be persisted: %v", err)
		}
	})

	t.Run("rejects an invalid cron before touching the store", func(t *testing.T) {
		s, st, _ := newTestScheduler(t)
		if _, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "not a cron", Enabled: true}); !errors.Is(err, ErrInvalidCron) {
			t.Fatalf("expected ErrInvalidCron, got %v", err)
		}
		list, _ := st.List(ctx)
		if len(list) != 0 {
			t.Errorf("expected nothing to be persisted, got %d schedules", len(list))
		}
	})

	t.Run("rejects a missing task name", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		if _, err := s.Create(ctx, Schedule{Cron: "0 2 * * *", Enabled: true}); err == nil {
			t.Error("expected an error for an empty task name")
		}
	})

}

func TestCreateRejectsAnIdThatAlreadyExists(t *testing.T) {
	ctx := context.Background()
	s, st, _ := newTestScheduler(t)
	first, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, err := s.Create(ctx, Schedule{ID: first.ID, TaskName: "other", Cron: "0 3 * * *", Enabled: true}); !errors.Is(err, ErrScheduleExists) {
		t.Errorf("expected ErrScheduleExists, got %v", err)
	}
	stored, _ := st.Get(ctx, first.ID)
	if stored.Cron != first.Cron {
		t.Errorf("expected the original cron to be untouched, got %q", stored.Cron)
	}
	if !stored.CreatedAt.Equal(first.CreatedAt) {
		t.Error("expected CreatedAt to be preserved")
	}
}

func TestCreateUndoesTheSaveWhenRegistrationFails(t *testing.T) {
	ctx := context.Background()
	st := NewMemStore()
	s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = s.ShutDown(ctx) })
	// A trigger builder that fails makes registration fail after the save.
	s.newTrigger = func(_ string) (quartz.Trigger, error) {
		return nil, errors.New("trigger boom")
	}

	if _, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true}); err == nil {
		t.Fatal("expected the create to fail")
	}
	list, _ := st.List(ctx)
	if len(list) != 0 {
		t.Errorf("expected the save to be undone, got %d schedules", len(list))
	}
}

// TestWritesRejectAnExpiredCron pins that a cron whose dates have all passed is
// reported with ErrCronExpired, so callers need not import go-quartz, while
// quartz.ErrTriggerExpired stays in the chain for callers that match it already.
func TestWritesRejectAnExpiredCron(t *testing.T) {
	ctx := context.Background()
	wantExpired := func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, ErrCronExpired) {
			t.Errorf("expected ErrCronExpired, got %v", err)
		}
		if !errors.Is(err, quartz.ErrTriggerExpired) {
			t.Errorf("expected quartz.ErrTriggerExpired in the chain, got %v", err)
		}
	}
	newScheduler := func(t *testing.T) (*Scheduler, *MemStore) {
		t.Helper()
		s, st, _ := newTestScheduler(t)
		s.newTrigger = cronAwareTrigger(time.Hour)
		return s, st
	}

	t.Run("create", func(t *testing.T) {
		s, st := newScheduler(t)
		_, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: expiredCron, Enabled: true})
		wantExpired(t, err)
		if list, _ := st.List(ctx); len(list) != 0 {
			t.Errorf("expected nothing to be persisted, got %d schedules", len(list))
		}
	})

	t.Run("update", func(t *testing.T) {
		s, st := newScheduler(t)
		created, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		updated := created.Schedule
		updated.Cron = expiredCron
		_, err = s.Update(ctx, updated)
		wantExpired(t, err)
		stored, _ := st.Get(ctx, created.ID)
		if !reflect.DeepEqual(stored, created.Schedule) {
			t.Errorf("expected the stored schedule to be unchanged:\n got %+v\nwant %+v", stored, created.Schedule)
		}
		if !hasJob(t, s, created.ID) {
			t.Error("expected the previous job to stay registered")
		}
	})

	t.Run("set enabled", func(t *testing.T) {
		s, st := newScheduler(t)
		// A disabled schedule is not registered, so an expired cron is accepted.
		created, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: expiredCron, Enabled: false})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		_, err = s.SetEnabled(ctx, created.ID, true)
		wantExpired(t, err)
		stored, _ := st.Get(ctx, created.ID)
		if !reflect.DeepEqual(stored, created.Schedule) {
			t.Errorf("expected the stored schedule to be unchanged:\n got %+v\nwant %+v", stored, created.Schedule)
		}
	})
}

// TestCreateBeforeADaylightSavingGapFiresAfterIt pins that a cron created in
// the last minutes before a change that skips an hour is not refused as
// expired, and fires after the change. New York skips 02:00 EST to 03:00 EDT
// on 2026-03-08: go-quartz asks `*/5` for 02:00, which time.Date makes
// 01:00 EST, before now, and reports expired.
func TestCreateBeforeADaylightSavingGapFiresAfterIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		newYork := loadLocation(t, "America/New_York")
		time.Sleep(time.Until(time.Date(2026, 3, 8, 6, 55, 0, 0, time.UTC))) // 01:55 EST
		enq := &fakeEnqueuer{}
		s, err := New(Cfg{Store: NewMemStore(), Enqueuer: enq, Logger: quietLogger(), Location: newYork})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := s.Start(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		// Shut down in the bubble even when the test fails, so its goroutines
		// exit.
		t.Cleanup(func() {
			if err := s.ShutDown(ctx); err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		})
		wantNext := func(t *testing.T, got ScheduleInfo, want time.Time) {
			t.Helper()
			if got.NextFireAt == nil || !got.NextFireAt.Equal(want) {
				t.Fatalf("expected the next fire at %v, got %v", want, got.NextFireAt)
			}
		}

		created, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "*/5 * * * *", Enabled: true})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantNext(t, created, time.Date(2026, 3, 8, 3, 0, 0, 0, edt))

		time.Sleep(time.Until(time.Date(2026, 3, 8, 3, 1, 0, 0, edt)))
		synctest.Wait() // the fire at 03:00 EDT has run
		if got := len(enq.snapshot()); got != 1 {
			t.Errorf("got %d fires, want 1", got)
		}
		got, err := s.Get(ctx, created.ID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantNext(t, got, time.Date(2026, 3, 8, 3, 5, 0, 0, edt))
	})
}

// TestSchedulerConcurrentCreates guards that the Scheduler's write path is
// serialized: a burst of concurrent Creates must all persist and all register,
// with no lost or duplicated jobs. It is the schedule package's only
// goroutine-concurrency test, so under -race it is what protects s.mu.
func TestSchedulerConcurrentCreates(t *testing.T) {
	ctx := context.Background()
	s, _, _ := newTestScheduler(t)

	const n = 20
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Each Create gets its own generated id, so none collide.
			_, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("concurrent Create failed: %v", err)
		}
	}

	list, err := s.List(ctx)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != n {
		t.Errorf("expected %d schedules, got %d", n, len(list))
	}
	for _, sch := range list {
		if !hasJob(t, s, sch.ID) {
			t.Errorf("schedule %s persisted but has no registered job", sch.ID)
		}
	}
}

func TestWritesBeforeStartAreRejected(t *testing.T) {
	ctx := context.Background()
	s, err := New(Cfg{Store: NewMemStore(), Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if _, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *"}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Create: expected ErrNotStarted, got %v", err)
	}
	if _, err := s.Update(ctx, Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 2 * * *"}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Update: expected ErrNotStarted, got %v", err)
	}
	if _, err := s.SetEnabled(ctx, uuid.New(), true); !errors.Is(err, ErrNotStarted) {
		t.Errorf("SetEnabled: expected ErrNotStarted, got %v", err)
	}
	if err := s.Delete(ctx, uuid.New()); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Delete: expected ErrNotStarted, got %v", err)
	}
}

func TestUpdate(t *testing.T) {
	ctx := context.Background()

	t.Run("replaces cron and params and re-registers", func(t *testing.T) {
		s, st, _ := newTestScheduler(t)
		created, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Params: json.RawMessage(`{"full":false}`), Enabled: true})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		updated := created.Schedule
		updated.Cron = "0 5 * * *"
		updated.Params = json.RawMessage(`{"full":true}`)
		got, err := s.Update(ctx, updated)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Cron != "0 0 5 * * *" {
			t.Errorf("expected the new normalized cron, got %q", got.Cron)
		}
		if !got.CreatedAt.Equal(created.CreatedAt) {
			t.Error("expected CreatedAt to be preserved")
		}
		if got.UpdatedAt.Before(created.UpdatedAt) {
			t.Error("expected UpdatedAt not to move backwards")
		}
		if !hasJob(t, s, created.ID) {
			t.Error("expected the job to still be registered")
		}
		if len(jobKeys(t, s)) != 1 {
			t.Errorf("expected exactly 1 job after an update, got %v", jobKeys(t, s))
		}
		stored, _ := st.Get(ctx, created.ID)
		if string(stored.Params) != `{"full":true}` {
			t.Errorf("expected the new params to be persisted, got %s", stored.Params)
		}
	})

	t.Run("disabling deregisters the job", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		created, _ := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		updated := created.Schedule
		updated.Enabled = false
		if _, err := s.Update(ctx, updated); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if hasJob(t, s, created.ID) {
			t.Error("expected the job to be deregistered")
		}
	})

	t.Run("reports a missing schedule", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		_, err := s.Update(ctx, Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		if !errors.Is(err, ErrScheduleNotFound) {
			t.Errorf("expected ErrScheduleNotFound, got %v", err)
		}
		_, err = s.Update(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		if !errors.Is(err, ErrScheduleNotFound) {
			t.Errorf("expected ErrScheduleNotFound for a nil id, got %v", err)
		}
	})

	t.Run("rejects an invalid cron and leaves the stored schedule alone", func(t *testing.T) {
		s, st, _ := newTestScheduler(t)
		created, _ := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		updated := created.Schedule
		updated.Cron = "not a cron"
		if _, err := s.Update(ctx, updated); err == nil {
			t.Fatal("expected an error for an invalid cron")
		}
		stored, _ := st.Get(ctx, created.ID)
		if stored.Cron != "0 0 2 * * *" {
			t.Errorf("expected the stored cron to be untouched, got %q", stored.Cron)
		}
	})

}

func TestUpdateRestoresThePreviousRecordWhenRegistrationFails(t *testing.T) {
	ctx := context.Background()
	st := NewMemStore()
	s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = s.ShutDown(ctx) })
	s.newTrigger = func(_ string) (quartz.Trigger, error) { return quartz.NewSimpleTrigger(time.Hour), nil }

	created, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	s.newTrigger = func(expr string) (quartz.Trigger, error) {
		if expr == "0 0 5 * * *" {
			return nil, errors.New("trigger boom")
		}
		return quartz.NewSimpleTrigger(time.Hour), nil
	}
	updated := created.Schedule
	updated.Cron = "0 5 * * *"
	if _, err := s.Update(ctx, updated); err == nil {
		t.Fatal("expected the update to fail")
	}
	stored, _ := st.Get(ctx, created.ID)
	if stored.Cron != "0 0 2 * * *" {
		t.Errorf("expected the previous cron to be restored, got %q", stored.Cron)
	}
	if !hasJob(t, s, created.ID) {
		t.Error("expected the previous job to be restored")
	}
}

// newRestoreScheduler starts a Scheduler over st holding an enabled schedule
// with cron, which Start cannot register, written straight to the store since
// Create refuses it, and returns it with the captured log.
func newRestoreScheduler(t *testing.T, st Store, cron string) (*Scheduler, Schedule, *logBuffer) {
	t.Helper()
	ctx := context.Background()
	prev := Schedule{ID: uuid.New(), TaskName: "scan", Cron: cron, Enabled: true, CreatedAt: time.Unix(1, 0)}
	if err := st.Save(ctx, prev); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	log, buf := captureLogger()
	s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: log})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s.newTrigger = cronAwareTrigger(time.Hour)
	if err := s.Start(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = s.ShutDown(ctx) })
	return s, prev, buf
}

// TestRestoringAnUnregisteredScheduleIsNotAnError pins that a rollback whose
// previous schedule has expired, or whose stored cron is invalid, logs at Info,
// not Error: Start skipped the previous schedule, so it had no job before the
// write either, and the store and the running jobs are still in step.
func TestRestoringAnUnregisteredScheduleIsNotAnError(t *testing.T) {
	ctx := context.Background()
	prevs := []struct {
		name    string
		cron    string
		wantMsg string
	}{
		{name: "expired cron", cron: expiredCron, wantMsg: "previous schedule has expired; nothing to restore"},
		{name: "invalid cron", cron: "not a cron", wantMsg: "previous schedule's cron is invalid; nothing to restore"},
	}
	for _, p := range prevs {
		wantLog := func(t *testing.T, buf *logBuffer, id uuid.UUID) {
			t.Helper()
			out := buf.String()
			if strings.Contains(out, "level=ERROR") {
				t.Errorf("expected no Error, got:\n%s", out)
			}
			want := `level=INFO msg="` + p.wantMsg + `" component=tempo/schedule scheduleId=` + id.String()
			if !strings.Contains(out, want) {
				t.Errorf("expected a line containing\n%s\ngot:\n%s", want, out)
			}
		}

		t.Run(p.name+"/update to an expired cron", func(t *testing.T) {
			st := NewMemStore()
			s, prev, buf := newRestoreScheduler(t, st, p.cron)
			updated := prev
			updated.Cron = "0 0 0 1 1 ? 2021"
			if _, err := s.Update(ctx, updated); !errors.Is(err, ErrCronExpired) {
				t.Fatalf("expected ErrCronExpired, got %v", err)
			}
			wantLog(t, buf, prev.ID)
			stored, _ := st.Get(ctx, prev.ID)
			if !reflect.DeepEqual(stored, prev) {
				t.Errorf("expected the previous record to be restored:\n got %+v\nwant %+v", stored, prev)
			}
		})

		t.Run(p.name+"/failed delete", func(t *testing.T) {
			wantErr := errors.New("db is readonly")
			st := &storeWithFailingDelete{MemStore: NewMemStore(), deleteErr: wantErr}
			s, prev, buf := newRestoreScheduler(t, st, p.cron)
			if err := s.Delete(ctx, prev.ID); !errors.Is(err, wantErr) {
				t.Fatalf("expected the store error, got %v", err)
			}
			wantLog(t, buf, prev.ID)
			stored, _ := st.Get(ctx, prev.ID)
			if !reflect.DeepEqual(stored, prev) {
				t.Errorf("expected the record to stay in the store:\n got %+v\nwant %+v", stored, prev)
			}
		})
	}
}

// TestRestoreFailureIsAnError is the counterpart of the test above: a restore
// that fails for any other reason leaves the store and the running jobs out of
// step, and stays an Error.
func TestRestoreFailureIsAnError(t *testing.T) {
	ctx := context.Background()
	log, buf := captureLogger()
	s, err := New(Cfg{Store: NewMemStore(), Enqueuer: &fakeEnqueuer{}, Logger: log})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s.newTrigger = cronAwareTrigger(time.Hour)
	if err := s.Start(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = s.ShutDown(ctx) })
	created, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Every registration now fails, the restore included.
	s.newTrigger = func(string) (quartz.Trigger, error) { return nil, errors.New("trigger boom") }
	updated := created.Schedule
	updated.Cron = "0 5 * * *"
	if _, err := s.Update(ctx, updated); err == nil {
		t.Fatal("expected the update to fail")
	}
	want := `level=ERROR msg="could not restore the previous job" component=tempo/schedule scheduleId=` + created.ID.String()
	if !strings.Contains(buf.String(), want) {
		t.Errorf("expected a line containing\n%s\ngot:\n%s", want, buf.String())
	}
}

func TestSetEnabled(t *testing.T) {
	ctx := context.Background()

	t.Run("toggles registration both ways", func(t *testing.T) {
		s, st, _ := newTestScheduler(t)
		created, _ := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})

		off, err := s.SetEnabled(ctx, created.ID, false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if off.Enabled {
			t.Error("expected Enabled=false")
		}
		if hasJob(t, s, created.ID) {
			t.Error("expected the job to be deregistered")
		}
		stored, _ := st.Get(ctx, created.ID)
		if stored.Enabled {
			t.Error("expected Enabled=false to be persisted")
		}

		on, err := s.SetEnabled(ctx, created.ID, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !on.Enabled {
			t.Error("expected Enabled=true")
		}
		if !hasJob(t, s, created.ID) {
			t.Error("expected the job to be registered again")
		}
	})

	t.Run("setting the current value is a no-op", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		created, _ := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		got, err := s.SetEnabled(ctx, created.ID, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !got.UpdatedAt.Equal(created.UpdatedAt) {
			t.Error("expected UpdatedAt not to change on a no-op")
		}
		if len(jobKeys(t, s)) != 1 {
			t.Errorf("expected exactly 1 job, got %v", jobKeys(t, s))
		}
	})

	t.Run("reports a missing schedule", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		if _, err := s.SetEnabled(ctx, uuid.New(), true); !errors.Is(err, ErrScheduleNotFound) {
			t.Errorf("expected ErrScheduleNotFound, got %v", err)
		}
	})

	t.Run("refuses to enable a stored cron that does not parse", func(t *testing.T) {
		st := NewMemStore()
		// Written straight to the store, since Create refuses it.
		prev := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "not a cron", Enabled: false, CreatedAt: time.Unix(1, 0)}
		if err := st.Save(ctx, prev); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		// The real trigger builder, so the error is the one production returns.
		s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := s.Start(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Cleanup(func() { _ = s.ShutDown(ctx) })

		_, err = s.SetEnabled(ctx, prev.ID, true)
		if !errors.Is(err, ErrInvalidCron) {
			t.Errorf("expected ErrInvalidCron, got %v", err)
		}
		if !errors.Is(err, quartz.ErrCronParse) {
			t.Errorf("expected quartz.ErrCronParse in the chain, got %v", err)
		}
		stored, _ := st.Get(ctx, prev.ID)
		if !reflect.DeepEqual(stored, prev) {
			t.Errorf("expected the stored schedule to be unchanged:\n got %+v\nwant %+v", stored, prev)
		}
	})
}

// TestSetEnabledRefusesAStoredRangeFromSeven pins that SetEnabled checks the
// day-of-week field of a stored 5-field cron as written, as ValidateCron does.
// go-quartz alone takes the untranslated 7-SAT, in Quartz Saturday only.
func TestSetEnabledRefusesAStoredRangeFromSeven(t *testing.T) {
	ctx := context.Background()
	st := NewMemStore()
	// Written straight to the store, since Create refuses it.
	prev := Schedule{ID: uuid.New(), TaskName: "scan", Cron: "0 3 * * 7-SAT", Enabled: false, CreatedAt: time.Unix(1, 0)}
	if err := st.Save(ctx, prev); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := s.Start(ctx); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Cleanup(func() { _ = s.ShutDown(ctx) })

	if _, err := s.SetEnabled(ctx, prev.ID, true); !errors.Is(err, ErrInvalidCron) {
		t.Errorf("expected ErrInvalidCron, got %v", err)
	}
	stored, _ := st.Get(ctx, prev.ID)
	if !reflect.DeepEqual(stored, prev) {
		t.Errorf("expected the stored schedule to be unchanged:\n got %+v\nwant %+v", stored, prev)
	}
}

func TestDelete(t *testing.T) {
	ctx := context.Background()

	t.Run("removes the schedule and its job", func(t *testing.T) {
		s, st, _ := newTestScheduler(t)
		created, _ := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		if err := s.Delete(ctx, created.ID); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if hasJob(t, s, created.ID) {
			t.Error("expected the job to be deregistered")
		}
		if _, err := st.Get(ctx, created.ID); !errors.Is(err, ErrScheduleNotFound) {
			t.Errorf("expected the schedule to be gone, got %v", err)
		}
	})

	t.Run("deleting a disabled schedule works", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		created, _ := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: false})
		if err := s.Delete(ctx, created.ID); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})

	t.Run("reports a missing schedule", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		if err := s.Delete(ctx, uuid.New()); !errors.Is(err, ErrScheduleNotFound) {
			t.Errorf("expected ErrScheduleNotFound, got %v", err)
		}
	})

	t.Run("restores the job when the store delete fails", func(t *testing.T) {
		wantErr := errors.New("db is readonly")
		st := &storeWithFailingDelete{MemStore: NewMemStore(), deleteErr: wantErr}
		s, err := New(Cfg{Store: st, Enqueuer: &fakeEnqueuer{}, Logger: quietLogger()})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		s.newTrigger = func(_ string) (quartz.Trigger, error) {
			return quartz.NewSimpleTrigger(time.Hour), nil
		}
		if err := s.Start(ctx); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		t.Cleanup(func() { _ = s.ShutDown(ctx) })

		created, err := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: true})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if err := s.Delete(ctx, created.ID); !errors.Is(err, wantErr) {
			t.Errorf("expected the store error to be wrapped, got %v", err)
		}
		if !hasJob(t, s, created.ID) {
			t.Error("expected the job to be restored after the failed delete")
		}
	})
}

func TestTrigger(t *testing.T) {
	ctx := context.Background()

	t.Run("enqueues the task with the stored params", func(t *testing.T) {
		s, _, enq := newTestScheduler(t)
		created, _ := s.Create(ctx, Schedule{
			TaskName: "scan",
			Cron:     "0 2 * * *",
			Params:   json.RawMessage(`{"full":true}`),
			Enabled:  true,
		})
		taskID, err := s.Trigger(ctx, created.ID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if taskID == uuid.Nil {
			t.Error("expected a task id")
		}
		calls := enq.snapshot()
		if len(calls) != 1 {
			t.Fatalf("expected 1 enqueue, got %d", len(calls))
		}
		if calls[0].name != "scan" || string(calls[0].params) != `{"full":true}` {
			t.Errorf("unexpected enqueue: %+v", calls[0])
		}
	})

	t.Run("works for a disabled schedule", func(t *testing.T) {
		s, _, enq := newTestScheduler(t)
		created, _ := s.Create(ctx, Schedule{TaskName: "scan", Cron: "0 2 * * *", Enabled: false})
		if _, err := s.Trigger(ctx, created.ID); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(enq.snapshot()) != 1 {
			t.Error("expected the task to be enqueued even though the schedule is disabled")
		}
	})

	t.Run("reports a missing schedule", func(t *testing.T) {
		s, _, _ := newTestScheduler(t)
		if _, err := s.Trigger(ctx, uuid.New()); !errors.Is(err, ErrScheduleNotFound) {
			t.Errorf("expected ErrScheduleNotFound, got %v", err)
		}
	})
}
