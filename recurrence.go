package gotasks

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/robfig/cron/v3"
)

// RecurrenceSpec is the interface for recurrence specifications.
// Implementations must implement the isRecurrenceSpec marker method.
type RecurrenceSpec interface {
	isRecurrenceSpec()
	// NextOccurrence computes the next run time after the given time.
	NextOccurrence(after time.Time) (time.Time, error)
	// ToStored converts the spec to its stored JSON representation.
	ToStored() (*StoredRecurrence, error)
}

// IntervalRecurrence schedules a task to recur at fixed intervals.
type IntervalRecurrence struct {
	// Every is the interval between runs.
	Every time.Duration

	// AnchorAt is an optional anchor time for computing occurrences.
	// If set, occurrences are computed relative to this anchor.
	AnchorAt *time.Time

	// CatchUp controls missed-run behavior.
	// If true, missed occurrences are replayed one at a time.
	// If false (default), the next occurrence is the next future time.
	CatchUp bool
}

func (IntervalRecurrence) isRecurrenceSpec() {}

// NextOccurrence returns the next run time after the given time.
func (r IntervalRecurrence) NextOccurrence(after time.Time) (time.Time, error) {
	if r.Every <= 0 {
		return time.Time{}, fmt.Errorf("%w: interval must be positive", ErrInvalidRecurrence)
	}

	if r.AnchorAt != nil {
		anchor := *r.AnchorAt
		if r.CatchUp {
			// Find the earliest missed occurrence after anchor that is > after - Every
			// (i.e., the next one after the last completed run)
			if after.Before(anchor) {
				return anchor, nil
			}
			elapsed := after.Sub(anchor)
			periods := int64(elapsed / r.Every)
			next := anchor.Add(time.Duration(periods) * r.Every)
			if !next.After(after) {
				next = next.Add(r.Every)
			}
			return next, nil
		}
		// No catch-up: find the next occurrence strictly after now
		if after.Before(anchor) {
			return anchor, nil
		}
		elapsed := after.Sub(anchor)
		periods := int64(elapsed/r.Every) + 1
		return anchor.Add(time.Duration(periods) * r.Every), nil
	}

	// No anchor: simply add interval to after
	return after.Add(r.Every), nil
}

// ToStored converts to stored representation.
func (r IntervalRecurrence) ToStored() (*StoredRecurrence, error) {
	data, err := json.Marshal(intervalRecurrenceData{
		EveryNanos: int64(r.Every),
		AnchorAt:   r.AnchorAt,
		CatchUp:    r.CatchUp,
	})
	if err != nil {
		return nil, err
	}
	return &StoredRecurrence{Kind: "interval", Data: data}, nil
}

type intervalRecurrenceData struct {
	EveryNanos int64      `json:"every_nanos"`
	AnchorAt   *time.Time `json:"anchor_at,omitempty"`
	CatchUp    bool       `json:"catch_up,omitempty"`
}

// CronRecurrence schedules a task using a cron expression.
type CronRecurrence struct {
	// Expr is a cron expression (5-field or extended).
	Expr string

	// Timezone is an optional IANA timezone name (e.g., "America/New_York").
	// If empty, UTC is used.
	Timezone string

	// CatchUp controls missed-run behavior.
	CatchUp bool
}

func (CronRecurrence) isRecurrenceSpec() {}

// NextOccurrence returns the next cron occurrence after the given time.
func (r CronRecurrence) NextOccurrence(after time.Time) (time.Time, error) {
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	sched, err := parser.Parse(r.Expr)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: %v", ErrInvalidRecurrence, err)
	}

	loc := time.UTC
	if r.Timezone != "" {
		loc, err = time.LoadLocation(r.Timezone)
		if err != nil {
			return time.Time{}, fmt.Errorf("%w: invalid timezone %q: %v", ErrInvalidRecurrence, r.Timezone, err)
		}
	}

	return sched.Next(after.In(loc)).UTC(), nil
}

// ToStored converts to stored representation.
func (r CronRecurrence) ToStored() (*StoredRecurrence, error) {
	data, err := json.Marshal(cronRecurrenceData{
		Expr:     r.Expr,
		Timezone: r.Timezone,
		CatchUp:  r.CatchUp,
	})
	if err != nil {
		return nil, err
	}
	return &StoredRecurrence{Kind: "cron", Data: data}, nil
}

type cronRecurrenceData struct {
	Expr     string `json:"expr"`
	Timezone string `json:"timezone,omitempty"`
	CatchUp  bool   `json:"catch_up,omitempty"`
}

// StoredRecurrence is the persisted form of a recurrence specification.
type StoredRecurrence struct {
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data"`
}

// ToSpec reconstructs a RecurrenceSpec from stored form.
func (sr *StoredRecurrence) ToSpec() (RecurrenceSpec, error) {
	if sr == nil {
		return nil, nil
	}
	switch sr.Kind {
	case "interval":
		var d intervalRecurrenceData
		if err := json.Unmarshal(sr.Data, &d); err != nil {
			return nil, fmt.Errorf("%w: failed to unmarshal interval recurrence: %v", ErrInvalidRecurrence, err)
		}
		return IntervalRecurrence{
			Every:    time.Duration(d.EveryNanos),
			AnchorAt: d.AnchorAt,
			CatchUp:  d.CatchUp,
		}, nil
	case "cron":
		var d cronRecurrenceData
		if err := json.Unmarshal(sr.Data, &d); err != nil {
			return nil, fmt.Errorf("%w: failed to unmarshal cron recurrence: %v", ErrInvalidRecurrence, err)
		}
		return CronRecurrence{
			Expr:     d.Expr,
			Timezone: d.Timezone,
			CatchUp:  d.CatchUp,
		}, nil
	default:
		return nil, fmt.Errorf("%w: unknown recurrence kind %q", ErrInvalidRecurrence, sr.Kind)
	}
}
