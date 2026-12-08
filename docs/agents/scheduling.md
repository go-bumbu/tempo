# Scheduling

`github.com/go-bumbu/tempo/schedule` keeps a persisted, runtime-editable
timetable and calls `AddRaw` on the runner when a schedule's cron expression
fires. It never runs tasks itself. `dbschedule` stores the timetable in SQL.

## Wiring

```go
store, err := dbschedule.New(db) // or schedule.NewMemStore(), lost on restart
if err != nil {
	return err
}
sched, err := schedule.New(schedule.Cfg{
	Store:    store,
	Enqueuer: runner, // *tempo.QueueRunner satisfies schedule.Enqueuer
	Location: loc,    // one time zone for every schedule; nil is time.Local
	Logger:   logger, // fire, skip and failure messages; nil is slog.Default()
	// MisfireThreshold: how late a fire may start and still run; 0 is one minute
})
if err != nil {
	return err
}
if err := sched.Start(ctx); err != nil { // ctx bounds only the initial read of the store
	return err
}
```

Set the runner up first (handlers registered, `StartBg` called), and on
shutdown stop the scheduler before the runner.

- `Start` loads the store and starts firing. It fails when the store cannot be
  read, and a failed `Start` can be retried. An enabled schedule that cannot
  be registered is skipped with a warning that says why: `skipping schedule:
  cron is invalid` or `skipping schedule: cron never fires again`. Any
  other registration failure is logged as a plain `skipping schedule` with the
  error. Calling `Start` again after it succeeded does nothing.
- `ShutDown(ctx)` stops firing and waits for in-flight fires. It returns
  `schedule.ErrUnsafeStop` when ctx ends first. `Wait()` blocks until it has
  finished.

## A schedule

```go
type Schedule struct {
	ID        uuid.UUID
	TaskName  string          // the task enqueued on every fire
	Cron      string          // 5-field Unix, or Quartz: 6 fields, 7 with a year
	Params    json.RawMessage // handed to the task verbatim on every fire
	Enabled   bool
	CreatedAt time.Time
	UpdatedAt time.Time
}
```

Several schedules may share a `TaskName`, which gives one task several
cadences with different params. `List` and `Get` return `ScheduleInfo`, which
adds `NextFireAt` (nil when disabled or not registered). After `Start`, an
enabled schedule with a nil `NextFireAt` is not running: usually its cron is
invalid (`ValidateCron` fails; fix it and save it again) or it never
fires again (see Limits). Any other registration failure is logged as a
plain `skipping schedule` with the error.

## Operations

| Call | Notes |
|---|---|
| `Create(ctx, s)` | Validates the cron, returning `ErrInvalidCron` when it is refused, and requires `TaskName`. Generates the id when it is `uuid.Nil`; honours a supplied id, returning `ErrScheduleExists` when it is taken. Stores the normalized cron: a 5-field one in its 6-field Quartz form, a 6- or 7-field one as written, trimmed. Returns `ErrCronExpired` when the schedule is enabled and its cron never fires again. |
| `Update(ctx, s)` | Replaces the whole schedule identified by `s.ID`, keeping `CreatedAt`. Fields left zero are stored zero, so an `Enabled` you forgot to set disables the schedule. Read, modify, write. Returns `ErrInvalidCron` when the cron is refused, and `ErrCronExpired` when the schedule is enabled and its cron never fires again. |
| `SetEnabled(ctx, id, on)` | Pauses or resumes without touching anything else. Returns `ErrInvalidCron` when resuming a schedule whose stored cron is invalid, and `ErrCronExpired` when resuming one whose cron never fires again. |
| `Delete(ctx, id)` | Removes the schedule and its job. |
| `Trigger(ctx, id)` | Enqueues the schedule's task now with its stored params, enabled or not. Works before `Start` and after `ShutDown`. Returns the task id; for a singleton task, the id of the task already in flight. |
| `List(ctx)`, `Get(ctx, id)` | Read, with `NextFireAt`. There is no lookup by task name: filter `List` on `TaskName`. |
| `Reload(ctx)` | Rebuilds the jobs from the store after something else wrote to it (a restore, manual SQL). |

`Create`, `Update`, `SetEnabled` and `Delete` return `ErrNotStarted` before
`Start`. Each one persists and reschedules in one call, so the store and the
running jobs stay in step.

`Update` replaces the whole schedule, so change one field by reading, modifying
and writing:

```go
// Change a schedule's cron.
info, err := sched.Get(ctx, id)
if err != nil {
	return err
}
s := info.Schedule
s.Cron = "30 4 * * *"
if _, err := sched.Update(ctx, s); err != nil {
	return err
}
```

`Create`, `Update` and `SetEnabled` return `ErrCronExpired` when an enabled
schedule's cron has no fire time left, for example `0 0 0 1 1 ? 2020`, whose
year field holds only past years. The write is undone, so the store keeps what
it held before. The error also matches `quartz.ErrTriggerExpired`, but match
`schedule.ErrCronExpired` so you need not import go-quartz. `ValidateCron`
does not check whether a cron has expired, so it accepts such a cron, and a
disabled schedule may store one.

When `Update`, `SetEnabled` or `Delete` fails after it changed the store or the
job, it puts back the previous schedule and its job; when `Create` fails after
it saved the schedule, it deletes it again. An undo step that fails is logged at
Error, since the store and the running jobs are then out of step:

- `could not undo a failed write`: `Update` or `SetEnabled` could not save the
  previous record back, so the store may keep the new record.
- `could not undo a failed create`: `Create` could not delete the record it
  saved, so the store may keep the new record.
- `could not restore the previous job` (`Update`, `SetEnabled`) or `could not
  restore the job after a failed delete` (`Delete`): the previous job could not
  be registered again.

A previous schedule whose cron has expired or is invalid is the exception to
the last item: it had no job before the write either, except when the last fire
of an expired one was due during the write; that fire is lost, like any missed
fire. That is logged at Info as `previous schedule has expired; nothing to
restore` or `previous schedule's cron is invalid; nothing to restore`.

To provision schedules idempotently, for instance one nightly schedule per
entity, derive the id from the entity:

```go
id := uuid.NewSHA1(uuid.NameSpaceURL, []byte("myapp/feeds/"+feedID+"/nightly"))
_, err := sched.Create(ctx, schedule.Schedule{
	ID:       id,
	TaskName: feedTaskName(feedID),
	Cron:     "0 3 * * *",
	Enabled:  true,
})
if err != nil && !errors.Is(err, schedule.ErrScheduleExists) {
	return err
}
```

## Cron expressions

- Both forms are accepted: 5-field Unix (`min hour dom month dow`) and
  Quartz, which has seconds first: 6 fields, 7 with a year. A 5-field cron is
  stored, and returned, in its 6-field Quartz form: `0 2 * * *` comes back as
  `0 0 2 * * *`. A 6- or 7-field one is stored as written, trimmed.
- The Quartz form takes an optional 7th field, the year, stored as written:
  `0 0 0 1 1 ? 2027` fires once, on 1 January 2027. Its years run from 1970 to
  `schedule.MaxCronYear`, 2261. go-quartz keeps fire times as int64
  nanoseconds, which end on 2262-04-11, so a later year would fire at a wrong
  time (`2263` fires in 1678). A year after 2261 is refused anywhere in the
  field: `2263`, `2260-2263`, `2261,2262` and `2262/2`. `*` and an open step
  that starts by 2261, such as `2027/2`, are accepted, and fire up to 2261
  (see Limits).
- In the 5-field form, day-of-week numbers are translated from Unix (0 or
  7 is Sunday) to Quartz (1 is Sunday). Quartz-only tokens (`L`, `5L`, `1#2`)
  are not translated, so in a 5-field expression they keep Quartz numbering:
  `0 3 * * 1#2` fires on the second Sunday. Write those in the 6-field form.
- Day-of-week ranges that end in 7 (also written `07`) or `SUN` are
  supported. Quartz counts Sunday first, so such a range is stored as the days
  up to Saturday plus Sunday: `5-7` is stored as `6-7,1` (Fri, Sat, Sun) and
  `0-7` as `1-7`. With a step, the step counts from the Unix start and the
  range is stored as a list: `1-7/2` becomes `2,4,6,1` (Mon, Wed, Fri, Sun).
  `SUN` at the start of a range that ends in 7 opens the week, as 0 does:
  `SUN-7` is every day, and `SUN-7/2` is stored as `1,3,5,7` (Sun, Tue, Thu,
  Sat). A range from 7 to 7 or `SUN`, or with `SUN` at both ends, such as
  `7-7`, `7-SUN`, `7-SUN/2`, `SUN-SUN` or `SUN-SUN/2`, is Sunday only.
  Wrapping ranges such as `5-2` are refused, and so is a range from 7 to
  another day, with or without a step, such as `7-0`, `7-5`, `7-5/2` or
  `7-SAT`: 7 is Sunday at the end of the week, so start the range at 0.
  Versions before this check read `7-5` as Sunday to Friday and `7-SAT` as
  every day. A 5-field cron with such a range written straight to the store
  (`Store.Save`, SQL) is skipped by `Start` and `Reload` as invalid, and
  `SetEnabled` refuses it; one stored through `Create` or `Update` is in the
  6-field form and keeps its meaning.
- A step from a single day is not the same as a step on a range to 7: `1/2`
  is stored as `2/2` and fires Mon, Wed, Fri, while `1-7/2` also fires on
  Sunday.
- A step from a single day counts from that day: `0/2` and `SUN/2` fire Sun,
  Tue, Thu and Sat. A step from 7 (also `07`), the last day of the week, is
  Sunday only: `7/2` is stored as `1`. Versions before this read it as Quartz
  `1/2`, Sun, Tue, Thu and Sat, so a 5-field `7/n` cron written straight to
  the store (`Store.Save`, SQL) now fires on Sundays only; one stored through
  `Create` or `Update` is in the 6-field form and keeps its days.
- A step applies to its own list element: `1-3/2,5` fires Mon, Wed, Fri.
- One of the two day fields must be `*` or `?`, in the 5-field form too:
  `0 0 29 2 1` is refused. Unix cron fires it when either day field matches,
  on 29 February and on every Monday in February; Quartz cannot express that.
- Each field takes values in its range only: seconds and minutes 0-59, hours
  0-23, day of month 1-31, month 1-12 or `JAN`-`DEC`, and day of week 1-7 or
  `SUN`-`SAT` in the Quartz form (0-7 in the 5-field form, translated first).
  A value outside it is refused wherever it appears: alone, in a list, at
  either end of a range, or at the start of a step. go-quartz alone takes one
  in a list and fires at another time, so `0,60 0 * * *` would fire at 01:00;
  it is refused. `L`, `W` and `#` forms are left to go-quartz, though `L-n`
  and `d#5` are still checked for a date that exists (next items), and the
  @-descriptors (`@daily`, `@weekly`, `@monthly`, `@yearly`, `@hourly`) are
  accepted.
- A cron must name a date that exists. One where no day of the day-of-month
  field exists in any month of the month field is refused: `30 2`, `31 2`,
  `30,31 2`, and 31 April, June, September or November. go-quartz alone would
  fire it on a day of the next month. One pair that exists is enough:
  `0 0 0 30 1,2 ?` fires on 30 January. 29 February exists only in a leap
  year, so a cron whose only date is 29 February is refused when its year
  field takes no leap year up to 2261: `0 0 0 29 2 ? 2027` and
  `0 0 0 29 2 ? 2029-2031` are refused, `0 0 0 29 2 ?` and
  `0 0 0 29 2 ? 2028` are accepted. `L-n`, n days before the last day of the
  month, exists only in a month of more than n days, so a cron is refused when
  no month of its month field has one: `0 0 0 L-31 * ?`, `0 0 0 L-30 2 ?` and
  `0 0 0 L-30 2,4 ?`. February counts 29 days when the cron takes a leap year,
  as with 29 February: `0 0 0 L-28 2 ?` and `0 0 0 L-28 2 ? 2028` are
  accepted, `0 0 0 L-28 2 ? 2027` is refused. go-quartz alone would fire such a
  cron on a wrong day. Any other day-of-month field of `*`, `?` or one using `L`
  or `W` is not checked, since it comes every month.
- A day of the week `d#5`, the fifth d of the month, with a year field must
  name a month that has a fifth d in one of the years it names, past years
  included: `0 0 1 ? 2 7#5 2025,2036,2037` is refused, since no February of
  those years has five Saturdays. go-quartz alone would search for one until
  the stack overflows, which crashes the process. Without a year field, or
  with `*`, every month has a fifth d in some years, so `0 0 1 ? 2 7#5` is
  accepted, and so is `0 0 1 ? 2 7#5 2048`.
- A schedule fires on its cron's dates only, except for a fire at a wall time
  that a change of the zone's offset skips, which moves forward by the gap and
  can land on the next date (see "Daylight saving changes"), and for the days of
  `L`, `LW` and `#` other than `#5`, which the scheduler takes from go-quartz
  without checking them (see Limits). go-quartz computes from now the first
  fire after a registration (`Create`, `Update`, `SetEnabled`, `Start`,
  `Reload`) or after a fire the scheduler missed, as after the host slept. From
  a time that is not one of the cron's dates it rolls a day the month lacks into
  the next month: alone, it would fire `0 0 0 31 * ?` registered on 2027-02-10
  on 2027-03-03, and `0 0 0 29 2 ?` registered in December 2026 on 2027-03-01.
  The scheduler checks the date of every fire go-quartz computes against the
  cron's year, month, day-of-month and day-of-week fields, in `Cfg.Location`,
  and searches on when the cron does not name it, so these fire on 2027-03-31
  and 2028-02-29. go-quartz also skips days of the week a cron names at the
  start of a month when the month field skips months: alone, it would fire
  `0 0 9 ? 1/3 MON-FRI` on 2025-04-03 after 2025-01-31, skipping 1 and 2 April.
  When a fire falls in a month that started after the time searched from, and
  the day-of-week field names days without `L`, and without `#` other than `#5`,
  the scheduler searches again from the start of that month, so this cron fires
  on 2025-04-01. go-quartz also skips fifth days of the week: when a month has
  no fifth d, it moves to the next month but keeps the day of the month it
  reached, so alone it would fire `0 0 12 ? * 1#5` on 2027-01-31 after
  2026-09-30, skipping 2026-11-29. The scheduler asks go-quartz for every d
  instead and keeps those from the 29th on, so this cron fires on 2026-11-29.
  go-quartz gets the W day of `nW` wrong. On a W day that is not the nth, as
  Friday the 14th for `15W`, it skips the rest of the day: alone, it would fire
  `0 0 9,17 15W * ?` at 09:00 on 2026-08-14, then on 2026-09-15. When it enters
  a month the cron names from a month or year the cron does not name, and the W
  day of that month is the 1st, it skips the month: alone, it would fire
  `0 0 17 2W 5 ?` on 2027-05-03 after 2026-04-20, skipping Friday 2026-05-01.
  The scheduler computes the W day of `nW` itself, by the Quartz rules: the
  weekday nearest the nth, or nearest the last day in a month of fewer than n
  days, never in another month, so Saturday the 1st moves on to Monday the 3rd.
  It takes the times of that day from the cron with day of month `*`, so these
  crons also fire at 17:00 on the 14th, and on 2026-05-01. A month whose W day
  the time zone skips has no fire: Pacific/Apia skipped Friday 2011-12-30, so
  `0 0 9 30W 12 ?` registered on 2011-12-01 fired next on Monday 2012-12-31. On
  an `LW` day that is not the last day of the month, go-quartz skips the rest of
  the day too, and the scheduler takes those fires from the cron with day of
  month `*`. With an hour field of `*` or `?`, go-quartz counts hours up to 59,
  so after 23:00 on an `L`, `W` or `#` day it fires at 00:00 the next day, a
  date it has not checked: alone, it would fire `0 0 * L * ?` on 2026-10-01
  after 23:00 on 2026-09-30. The scheduler asks go-quartz for hours `0-23`
  instead, so this cron fires on 2026-10-31. For the fires at a daylight saving
  change, see "Daylight saving changes".
- Validate user input with `schedule.ValidateCron(expr)` before storing it.
  `Create` and `Update` validate too, and the scheduler checks a stored cron
  the same way before it registers it, so `Start`, `Reload` and `SetEnabled`
  skip or refuse a stored one that fails. Every refusal wraps
  `schedule.ErrInvalidCron`, and its message says why.
  `schedule.NormalizeCron(expr)` returns the stored form.

## Daylight saving changes

A cron names wall times in `Cfg.Location`. Across a daylight saving change the
scheduler goes on in wall time, as Java Quartz does:

- **A fire in a skipped hour moves forward by the gap.** `0 30 2 * * ?` fires
  at 03:30 on the day clocks go forward, in Europe/Zurich (2027-03-28) and in
  America/New_York (03:30 EDT on 2026-03-08), and at 02:30 again the next
  day. Where the gap is at midnight, the fire moves to 01:00 on its own date:
  America/Santiago skips midnight on Sunday 2025-09-07, and `0 0 0 * * ?`,
  `0 0 0 ? * SUN` and `0 0 0 ? * 1#1` all fire that day at 01:00. A fire late
  in the evening can move onto the next date: America/Nuuk skipped Saturday
  23:00 to Sunday 00:00 on 2024-03-30, so `0 30 23 ? * SAT` fired on Sunday
  2024-03-31 at 00:30. A change that skips a whole date moves a fire on that
  date onto the next: Pacific/Apia went from -10 to +14 and skipped Friday
  2011-12-30, so `0 0 12 30 12 ?` and `0 0 12 ? 12 FRI` fired on Saturday
  2011-12-31 at 12:00. This holds however far ahead of the search the change
  is: `0 30 2 ? 3 1#2` in New York fires at 03:30 EDT on the second Sunday of
  March every year, and `0 0 0 ? 9 1#1` in Santiago at 01:00 on Sunday
  2026-09-06, a year after its fire on 2025-09-07. A W day of `nW` that the
  zone skips does not move: that month has no fire (see "Cron expressions").
- **Only the first fire in a skipped hour is kept**, as in Quartz: the search
  after it goes on from the wall time it moved to. `0 0,30 2 * * ?` in
  Europe/Berlin fires at 03:00 on 2026-03-29 and loses 02:30. Africa/Cairo
  and Asia/Beirut skip midnight, so `0 0,30 0 * * ?` fires at 01:00 on the
  day of the change (Cairo 2026-04-24, Beirut 2026-03-29) and loses 00:30.
  A fire that moves onto a time the cron also names fires once:
  `0 30 2,3 * * ?` in New York fires once at 03:30 EDT on 2026-03-08. A cron
  that fires every few minutes goes on after the gap: `*/5 * * * *` in New
  York fires at 01:55 EST, then at 03:00 EDT.
- **A repeated hour fires once, in its first pass**, east and west of UTC: the
  wall clock never goes back. `*/5 * * * *` in New York fires at 01:55 EDT on
  2026-11-01, then at 02:00 EST, and not through 01:00-01:55 EST again.
  `0 30 2 * * ?` in Berlin fires at 02:30 CEST on 2026-10-25, not at 02:30
  CET, and `0 30 2 28 10 ?` registered in Berlin in January 2012 fired at
  02:30 CEST on 2012-10-28. The days of `nW` and `LW` follow the same rule:
  `0 30 23 31W 10 ?` in Cairo fired at 23:30 EEST on Thursday 2024-10-31, the
  first pass.
- **A search that starts inside a change resumes on the wall clock.** A cron
  registered, or a next fire computed after a missed one, in the hour before
  a gap or in the second pass of a repeated hour goes on from the wall time
  then: `0 0 2 * * ?` registered in New York at 01:30 EST on 2026-03-08 fires
  at 03:00 EDT that day, and `*/5 * * * *` registered at 01:00 EST on
  2026-11-01, in the second pass, fires at 01:05 EST.
- **A cron does not expire at a change.** A running schedule goes on across
  it, and `Create`, `Update` and `SetEnabled` accept a cron just before one:
  `*/5 * * * *` created in New York at 01:55 EST on 2026-03-08 fires at
  03:00 EDT, and `0 0,30 * * * ?` in Santiago fires at 23:30 on 2025-09-06,
  then at 01:00 and 01:30 on the 7th. A cron with no date left still expires
  (see "An expired schedule stays enabled").

## Limits

- **One process per store.** Two schedulers on one `tempo_schedules` table
  each fire every enabled schedule, so a nightly job runs twice. `Create`'s
  existence check is only serialized within one process. There is no leader
  election: run one scheduling process per store, or give each process its
  own store.
- **One time zone for every schedule.** `Cfg.Location` applies to all of them;
  a schedule cannot carry its own zone. Nil means `time.Local`, the server's
  zone, which in a container is often UTC. When your users' wall clock is not
  the server's, set `Location` explicitly, for example from
  `time.LoadLocation("Europe/Zurich")`.
- **Fires missed while stopped, or later than `MisfireThreshold`, are dropped.**
  Fires due while the process was down, or before `Start`, are skipped; the next
  fire is computed from now. For catch-up, check at startup when the task last
  ran and call `Trigger`. A fire that starts late in a running scheduler, held
  by a GC pause, load or a host sleep, still runs when it is at most
  `Cfg.MisfireThreshold` late, one minute by default. The fires due after it, up
  to now, then run one after another: with the default, `*/10 * * * * ?` held
  for 35 seconds fires 4 times at once. A fire later than the threshold is
  skipped, and so are the fires after it; the next fire is computed from now. A
  negative threshold is refused by `New`.
- **A fire does not wait for the previous run.** Each fire enqueues a new task,
  even while the last one is still waiting or running. To avoid overlapping
  runs, register the task with `WithMaxParallelism(1)` (fires queue behind the
  current run) or `WithSingleton()` (the fire is skipped).
- **A coalesced fire is skipped.** With `WithSingleton()`, a fire that finds
  the task in flight is logged at Info as skipped and dropped. It does not run
  later.
- **A fire that cannot be enqueued is dropped.** On `ErrQueueFull` the fire is
  logged at Warn and not retried.
- **A fire for a name with no handler** is enqueued, and the task fails. Delete
  an entity's schedules before you unregister its task.
- **An expired schedule stays enabled.** A schedule whose dates have all
  passed, such as `0 0 0 1 1 ? 2020`, has no next fire. `Create`, `Update` and
  `SetEnabled` refuse to enable one, but a row stored before its last date
  passed, or restored from a backup, is still enabled in the store. `Start` and
  `Reload` skip it with the warning `skipping schedule: cron never fires
  again`, and do not write to the store, so it stays `Enabled` with a nil
  `NextFireAt`. A running schedule also loses its job after its last fire.
  Give it a new cron or disable it.
- **No fire after 2261.** go-quartz keeps fire times as int64 nanoseconds,
  which end on 2262-04-11, and wraps a later one to a time in the past. The
  scheduler never registers such a time: once a cron's next fire would fall
  after `schedule.MaxCronYear`, 2261, or at or before the fire it follows, the
  cron has expired. Every schedule, a `*` year included, stops after its last
  fire in 2261, and an open year step such as `2027/300` stops after 2027.
- **The days of `L`, `LW` and `#` other than `#5` are go-quartz's.** For a day
  field using them (`L`, `L-2`, `LW`, `6L`, `6#3`), the scheduler checks only
  the month and year of a fire, not its day, so a go-quartz bug in those days is
  not caught. The day of `d#5` it checks: it asks go-quartz for every d and
  keeps those from the 29th on. It corrects the two it knows (see Cron
  expressions): it takes the fires of an `LW` day after a time on it from the
  cron with day of month `*`, and it asks for an hour field of `*` or `?` as
  `0-23`. The W day of `nW`, as `15W`, is not go-quartz's: the scheduler
  computes it.
- **`NextFireAt` is nil before `Start`.** No job is registered until `Start`,
  so `List` and `Get` called before it return a nil `NextFireAt` for every
  schedule, enabled or not.

## `dbschedule`

`dbschedule.New(db *gorm.DB)` runs `AutoMigrate` for `tempo_schedules` and is
safe to call more than once. The table name is fixed. There is no unique index
on `task_name`, because several schedules may drive one task.
