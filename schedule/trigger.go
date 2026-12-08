package schedule

import (
	"time"

	"github.com/reugn/go-quartz/quartz"
)

// cronTrigger is the trigger the Scheduler registers for a cron: go-quartz's
// CronTrigger, with the fire times it gets wrong caught. go-quartz keeps fire
// times as int64 Unix nanoseconds, so one after 2262-04-11 wraps to a time in
// the past (see MaxCronYear); cronTrigger reports such a cron as expired.
type cronTrigger struct {
	quartz *quartz.CronTrigger
	loc    *time.Location
}

var _ quartz.Trigger = (*cronTrigger)(nil)

// newCronTrigger builds the trigger for expr, a cron in the Quartz form, whose
// fire times are in loc.
func newCronTrigger(expr string, loc *time.Location) (*cronTrigger, error) {
	q, err := quartz.NewCronTriggerWithLoc(expr, loc)
	if err != nil {
		return nil, err
	}
	return &cronTrigger{quartz: q, loc: loc}, nil
}

// NextFireTime returns the first fire after prev, in Unix nanoseconds. It
// returns quartz.ErrTriggerExpired, as go-quartz does for a cron with no fire
// left, when go-quartz returns a time at or before prev, which is a fire time
// that wrapped, or one in a year after MaxCronYear, past which fire times wrap.
func (t *cronTrigger) NextFireTime(prev int64) (int64, error) {
	next, err := t.quartz.NextFireTime(prev)
	if err != nil {
		return 0, err
	}
	if next <= prev || time.Unix(0, next).In(t.loc).Year() > MaxCronYear {
		return 0, quartz.ErrTriggerExpired
	}
	return next, nil
}

// Description returns go-quartz's description of the cron trigger.
func (t *cronTrigger) Description() string {
	return t.quartz.Description()
}
