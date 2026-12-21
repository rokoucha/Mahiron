package model

// EITRevision identifies the schedule subtable that supplied an event.
// Reception orders buffered writes within this process; it is not a timestamp
// or a version counter shared by independently operated actual/other tables.
type EITRevision struct {
	Source    string
	TableID   uint8
	Version   uint8
	Reception uint64
}

func (r EITRevision) Other() bool { return r.TableID >= 0x60 && r.TableID <= 0x6F }

// PreferTo compares reception order only within one source. Actual EIT is
// authoritative over other EIT (TR-B15 6.1.1-6.1.2); their versions are unrelated.
func (r EITRevision) PreferTo(previous EITRevision) bool {
	if r.Other() != previous.Other() {
		return !r.Other()
	}
	if r.Other() && r.Source != previous.Source {
		return false
	}
	return r.Reception >= previous.Reception
}

// ScheduleSnapshot includes empty sections, whose newer versions must also
// retire buffered events from an older subtable version.
type ScheduleSnapshot struct {
	Service   ServiceKey
	Revisions []EITRevision
	Events    []Event
	Coverage  []ScheduleCoverage
}

// ScheduleCoverage is one basic schedule table group that arrived in full at
// its current versions. Each segment lists every event that starts in it
// (TR-B14 4.13.15), so a stored event that starts in a segment and is not in
// EventIDs was cancelled or moved out of the group's schedule.
type ScheduleCoverage struct {
	Segments []ScheduleSegment
	// EventIDs are the events of the group's sections at their current
	// versions, wherever they start.
	EventIDs []uint16
}

// ScheduleSegment is three hours of one subtable, from StartAt to EndAt in
// Unix milliseconds.
type ScheduleSegment struct {
	Revision EITRevision
	StartAt  int64
	EndAt    int64
}

// PresentFollowingSnapshot contains both sections of one p/f subtable version.
// Empty sections are significant: absence from both slots ends an event.
type PresentFollowingSnapshot struct {
	// ObservedAt is the reception time in Unix milliseconds, not event time.
	ObservedAt int64
	Service    ServiceKey
	Events     []Event
}
