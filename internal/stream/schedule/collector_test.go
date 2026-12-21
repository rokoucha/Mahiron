package schedule

import (
	"testing"
	"time"

	"github.com/21S1298001/mahiron/internal/isdb"
	"github.com/21S1298001/mahiron/internal/model"
)

var testService = model.ServiceKey{NetworkID: 4, StreamID: 0x4010, ServiceID: 101}

// testNow is JST midnight, so that no segment of today counts as elapsed.
var testNow = time.Date(2026, 9, 24, 15, 0, 0, 0, time.UTC)

func section(tableID, number, last, version uint8, events ...model.Event) Section {
	return Section{
		TableID: tableID,
		Header: isdb.SectionHeader{
			TableIDExtension:   testService.ServiceID,
			Version:            version,
			SectionNumber:      number,
			LastSectionNumber:  last,
			CurrentNext:        true,
			LastTableID:        tableID,
			SegmentLastSection: number,
		},
		Service: testService,
		Events:  events,
	}
}

func event(id uint16, name string) model.Event {
	start := int64(id) * 1000
	return model.Event{Key: testService, EventID: id, StartAt: &start, Name: name}
}

func extendedEvent(id uint16, item string) model.Event {
	return model.Event{Key: testService, EventID: id, Extended: []model.ExtendedBlock{{
		Language: "jpn",
		Items:    []model.ExtendedItem{{Name: item, Text: item + " text"}},
	}}}
}

// observe feeds the sections and returns the last schedule update.
func observe(t *testing.T, c *Collector, sections ...Section) model.ScheduleUpdate {
	t.Helper()
	var last model.ScheduleUpdate
	for _, s := range sections {
		if err := c.Observe(s, testNow, func(update model.ScheduleUpdate) error {
			last = update
			return nil
		}, nil); err != nil {
			t.Fatal(err)
		}
	}
	return last
}

func eventIDs(events []model.Event) []uint16 {
	ids := make([]uint16, len(events))
	for i, e := range events {
		ids[i] = e.EventID
	}
	return ids
}

func equalIDs(a, b []uint16) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestCollectorCompletesAndOrdersEvents(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	update := observe(t, c,
		section(0x50, 0, 0, 1, event(3, "three"), event(1, "one")),
	)
	if !update.BasicObserved || !update.BasicComplete || update.ExtendedComplete {
		t.Fatalf("update = %+v, want complete basic and unknown extended", update)
	}
	if got := eventIDs(update.Events()); !equalIDs(got, []uint16{1, 3}) {
		t.Fatalf("events = %v, want [1 3]", got)
	}
}

func TestCollectorVersionReplacesOnlyItsSection(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	observe(t, c,
		section(0x50, 0, 8, 1, event(1, "one")),
		section(0x50, 8, 8, 1, event(2, "two")),
	)
	update := observe(t, c, section(0x50, 8, 8, 2))
	if got := eventIDs(update.Events()); !equalIDs(got, []uint16{1}) {
		t.Fatalf("events = %v, want the emptied section's event removed", got)
	}
}

func TestCollectorDuplicateSectionMakesNoProgress(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	s := section(0x50, 0, 0, 1, event(1, "one"))
	observe(t, c, s)
	calls := 0
	if err := c.Observe(s, testNow, func(model.ScheduleUpdate) error {
		calls++
		return nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("duplicate section reported %d updates, want none", calls)
	}
}

func TestCollectorMergesExtendedIntoBasicEvents(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	extendedOnly := observe(t, c, section(0x58, 0, 0, 1, extendedEvent(1, "cast"), extendedEvent(9, "orphan")))
	if extendedOnly.BasicObserved {
		t.Fatal("extended tables alone must not make the service observed")
	}
	if got := extendedOnly.Events(); len(got) != 0 {
		t.Fatalf("events = %+v, want none before a basic table", got)
	}
	update := observe(t, c, section(0x50, 0, 0, 1, event(1, "one")))
	events := update.Events()
	if got := eventIDs(events); !equalIDs(got, []uint16{1}) {
		t.Fatalf("events = %v, want only the basic table's event", got)
	}
	if len(events[0].Extended) != 1 || events[0].Extended[0].Items[0].Name != "cast" || events[0].Name != "one" {
		t.Fatalf("event = %+v, want name and extended description", events[0])
	}
}

func TestCollectorEventsFollowNewSections(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	first := observe(t, c, section(0x50, 0, 8, 1, event(1, "one")))
	if got := eventIDs(first.Events()); !equalIDs(got, []uint16{1}) {
		t.Fatalf("events = %v, want [1]", got)
	}
	observe(t, c, section(0x50, 8, 8, 1, event(2, "two")))
	// An earlier update's Events reflects sections that arrived since.
	if got := eventIDs(first.Events()); !equalIDs(got, []uint16{1, 2}) {
		t.Fatalf("events = %v, want [1 2]", got)
	}
}

func TestCollectorEventsAreCopies(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	update := observe(t, c, section(0x50, 0, 0, 1, event(1, "one")))
	events := update.Events()
	events[0].Name = "changed"
	if got := update.Events()[0].Name; got != "one" {
		t.Fatalf("name = %q, want the collector's events unchanged", got)
	}
}

func TestCollectorPresentFollowing(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	var got model.PresentFollowing
	onPF := func(pf model.PresentFollowing) error {
		got = pf
		return nil
	}
	for _, s := range []Section{section(0x4E, 0, 1, 1, event(1, "now")), section(0x4E, 1, 1, 1, event(2, "next"))} {
		if err := c.Observe(s, testNow, nil, onPF); err != nil {
			t.Fatal(err)
		}
	}
	if got.Present == nil || got.Present.EventID != 1 || got.Following == nil || got.Following.EventID != 2 {
		t.Fatalf("present/following = %+v", got)
	}
}

func TestCollectorMMTTables(t *testing.T) {
	c := NewCollector(isdb.ScheduleMMT)
	if update := observe(t, c, section(0x50, 0, 0, 1, event(1, "ts"))); update.Service != (model.ServiceKey{}) {
		t.Fatalf("TS table reported %+v on an MMT collector", update)
	}
	update := observe(t, c, section(0x8C, 0, 0, 1, event(1, "mmt")))
	if !update.BasicComplete || len(update.Events()) != 1 {
		t.Fatalf("update = %+v, want the MH-EIT schedule", update)
	}
}

func TestCollectorPreservesSubtableGenerationAcrossSectionsAndWrap(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS, "source-A")
	first := observe(t, c, section(0x50, 0, 1, 31, event(1, "old"))).Events()[0]
	if first.EITRevision == nil || first.EITRevision.Version != 31 {
		t.Fatal("missing section version")
	}
	update := observe(t, c, section(0x50, 1, 1, 31, event(2, "same version")))
	for _, e := range update.Events() {
		if e.EITRevision.Reception != first.EITRevision.Reception {
			t.Fatal("one subtable version received different generations")
		}
	}
	newer := observe(t, c, section(0x50, 0, 1, 0, event(1, "new"))).Events()[0]
	if newer.Name != "new" || newer.EITRevision.Version != 0 || newer.EITRevision.Reception <= first.EITRevision.Reception {
		t.Fatalf("wrap lost: %#v", newer)
	}
	if first.Name != "old" || first.EITRevision.Version != 31 {
		t.Fatal("buffered snapshot mutated")
	}
	duplicate := observe(t, c, section(0x50, 0, 1, 0, event(1, "new")))
	if duplicate.Service != (model.ServiceKey{}) {
		t.Fatal("unchanged version was restamped")
	}
}

func TestCollectorReportsEmptyBasicVersion(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS, "source-A")
	old := observe(t, c, section(0x50, 0, 0, 2, event(1, "old"))).Events()[0]
	update := observe(t, c, section(0x50, 0, 0, 3))
	if len(update.Events()) != 0 {
		t.Fatal("removed section event survived")
	}
	revisions := update.Revisions()
	if len(revisions) != 1 || revisions[0].Version != 3 || revisions[0].Reception <= old.EITRevision.Reception {
		t.Fatalf("empty version missing: %#v", revisions)
	}
}

func TestCollectorRejectsRetiredVersionReplay(t *testing.T) {
	for _, table := range []uint8{0x50, 0x58} {
		c := NewCollector(isdb.ScheduleTS, "source-A")
		observe(t, c, section(0x50, 0, 0, 1, event(1, "basic")))
		observe(t, c, section(table, 0, 0, 5, event(1, "five")))
		latest := observe(t, c, section(table, 0, 0, 6, event(1, "six")))
		replay := observe(t, c, section(table, 0, 0, 5, event(1, "five")))
		if replay.Service != (model.ServiceKey{}) {
			t.Fatalf("retired version replay accepted for %#x", table)
		}
		revisions := latest.Revisions()
		found := false
		for _, r := range revisions {
			if r.TableID == table {
				found = true
				if r.Version != 6 {
					t.Fatal("current version regressed")
				}
			}
		}
		if !found {
			t.Fatal("latest table revision lost")
		}
	}
}

func TestCollectorAllowsObservedFullVersionCycle(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS, "source-A")
	var previous uint64
	for version := 0; version <= 32; version++ {
		update := observe(t, c, section(0x50, 0, 0, uint8(version%32), event(1, "version")))
		if update.Service == (model.ServiceKey{}) {
			t.Fatalf("legitimate cycle rejected at %d", version)
		}
		revision := update.Events()[0].EITRevision
		if revision.Reception <= previous {
			t.Fatal("full cycle did not advance")
		}
		previous = revision.Reception
	}
}

func TestCollectorLazyDecodeAndReceptionMetadata(t *testing.T) {
	c := NewCollector(isdb.ScheduleMMT)
	calls := 0
	s := section(0x94, 0, 0, 1)
	s.DecodeEvents = func() []model.Event { calls++; return []model.Event{event(1, "one")} }
	first := observe(t, c, s)
	if first.Reception == nil || !first.ExtendedObserved || first.Reception.VersionChanged {
		t.Fatalf("first metadata = %#v", first)
	}
	if err := c.Observe(s, testNow, nil, nil); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("duplicate decoded %d times", calls)
	}
	s.Header.Version = 2
	update := observe(t, c, s)
	if calls != 2 || !update.Reception.VersionChanged || !update.Reception.CoverageReset || update.Reception.PreviousVersion != 1 {
		t.Fatalf("metadata = %#v, decodes = %d", update.Reception, calls)
	}
}

func timedEvent(id uint16, start time.Time) model.Event {
	at := start.UnixMilli()
	return model.Event{Key: testService, EventID: id, StartAt: &at, Name: "timed", Language: "jpn"}
}

func TestCollectorCoverageDatesSegmentsFromEvents(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	day := testNow // 00:00 JST
	update := observe(t, c,
		section(0x50, 0, 8, 1, timedEvent(1, day.Add(15*time.Minute))),
		section(0x50, 8, 8, 1),
	)
	coverage := update.Coverage()
	if len(coverage) != 1 {
		t.Fatalf("coverage = %+v", coverage)
	}
	segments := coverage[0].Segments
	if len(segments) != 2 || segments[0].StartAt != day.UnixMilli() || segments[1].StartAt != day.Add(3*time.Hour).UnixMilli() || segments[1].EndAt != day.Add(6*time.Hour).UnixMilli() {
		t.Fatalf("segments = %+v", segments)
	}
	if segments[0].Revision.TableID != 0x50 || segments[0].Revision.Version != 1 {
		t.Fatalf("revision = %+v", segments[0].Revision)
	}
	if !equalIDs(coverage[0].EventIDs, []uint16{1}) {
		t.Fatalf("event IDs = %v", coverage[0].EventIDs)
	}
}

func TestCollectorCoverageNeedsConsistentEvents(t *testing.T) {
	day := testNow
	for name, sections := range map[string][]Section{
		"no events":       {section(0x50, 0, 0, 1)},
		"outside segment": {section(0x50, 0, 0, 1, timedEvent(1, day.Add(4*time.Hour)))},
		"disagree":        {section(0x50, 0, 8, 1, timedEvent(1, day)), section(0x50, 8, 8, 1, timedEvent(2, day.Add(27*time.Hour)))},
	} {
		t.Run(name, func(t *testing.T) {
			c := NewCollector(isdb.ScheduleTS)
			if coverage := observe(t, c, sections...).Coverage(); len(coverage) != 0 {
				t.Fatalf("coverage = %+v", coverage)
			}
		})
	}
}

func TestCollectorKeepsEmptyShortEventText(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	renamed := event(1, "news")
	renamed.Language = "jpn"
	old := event(1, "documentary")
	old.Description = "documentary description"
	old.Language = "jpn"
	observe(t, c, section(0x50, 0, 1, 1, old), section(0x50, 1, 1, 1))
	// The newer section renames the event and empties its description.
	update := observe(t, c, section(0x50, 1, 1, 2, renamed))
	for _, e := range update.Events() {
		if e.EventID == 1 && (e.Name != "news" || e.Description != "") {
			t.Fatalf("event = %+v", e)
		}
	}
}

func TestCollectorCoverageDatesLaterSubtables(t *testing.T) {
	c := NewCollector(isdb.ScheduleTS)
	day := testNow
	header := func(s Section) Section {
		s.Header.LastTableID = 0x51
		return s
	}
	observe(t, c, header(section(0x50, 0, 0, 1, timedEvent(1, day.Add(time.Hour)))))
	// 0x51 starts four days after the group's first day.
	update := observe(t, c, header(section(0x51, 0, 0, 1, timedEvent(2, day.Add(4*24*time.Hour+2*time.Hour)))))
	coverage := update.Coverage()
	if len(coverage) != 1 || len(coverage[0].Segments) != 2 {
		t.Fatalf("coverage = %+v", coverage)
	}
	if got, want := coverage[0].Segments[1].StartAt, day.Add(4*24*time.Hour).UnixMilli(); got != want {
		t.Fatalf("0x51 segment start = %d, want %d", got, want)
	}
}
