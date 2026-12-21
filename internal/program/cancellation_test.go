package program

import (
	"context"
	"testing"

	"github.com/21S1298001/mahiron/internal/db"
	"github.com/21S1298001/mahiron/internal/model"
)

var cancelKey = model.ServiceKey{NetworkID: 32736, StreamID: 32736, ServiceID: 1024}

const minute = int64(60000)

func scheduled(id uint16, startMin, durMin int64, revision model.EITRevision) model.Event {
	start := startMin * minute
	dur := int(durMin * minute)
	return model.Event{Key: cancelKey, EventID: id, Name: "event", Language: "jpn", StartAt: &start, DurationMS: &dur, EITRevision: &revision}
}

func segment(revision model.EITRevision, startMin int64) model.ScheduleSegment {
	return model.ScheduleSegment{Revision: revision, StartAt: startMin * minute, EndAt: (startMin + 180) * minute}
}

func stored(t *testing.T, m *Manager, id uint16) bool {
	t.Helper()
	_, ok, err := m.Get(context.Background(), ProgramID(cancelKey.NetworkID, cancelKey.ServiceID, id))
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

// Issue #340: a newer version that drops events deletes them even when no
// other event takes their time.
func TestUpsertScheduleRemovesCancelledEvents(t *testing.T) {
	ctx := context.Background()
	database, err := db.OpenInMemory()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	publisher := &fakeProgramEventPublisher{}
	m := NewManager(NewSQLiteStore(database), publisher)

	v1 := model.EITRevision{TableID: 0x50, Version: 1, Reception: 1}
	if err := m.UpsertSchedule(ctx, model.ScheduleSnapshot{Service: cancelKey, Revisions: []model.EITRevision{v1}, Events: []model.Event{
		scheduled(6839, 15, 1, v1),
		scheduled(6840, 16, 5, v1),
		scheduled(3089, 35, 59, v1),
		scheduled(7000, 200, 30, v1), // next segment
	}}); err != nil {
		t.Fatal(err)
	}
	// A cut-in event only p/f described, and one on the p/f tables now.
	cutIn := model.Event{Key: cancelKey, EventID: 6835, Name: "news", StartAt: testPtr(10 * minute), DurationMS: testPtr(int(5 * minute))}
	if err := m.UpsertEvents(ctx, []model.Event{cutIn}); err != nil {
		t.Fatal(err)
	}
	present := scheduled(3088, 100, 10, v1)
	present.EITPresent = true
	present.EITRevision = nil
	if err := m.UpsertPresentFollowing(ctx, model.PresentFollowingSnapshot{Service: cancelKey, Events: []model.Event{present}}); err != nil {
		t.Fatal(err)
	}
	m.flushEvents()
	publisher.events = nil

	v2 := model.EITRevision{TableID: 0x50, Version: 2, Reception: 2}
	snapshot := model.ScheduleSnapshot{Service: cancelKey, Revisions: []model.EITRevision{v2},
		Events: []model.Event{
			scheduled(64864, 45, 20, v2),
			scheduled(3089, 122, 58, v2),
			scheduled(6839, 15, 1, v1), // an older section still lists it
		},
		Coverage: []model.ScheduleCoverage{{Segments: []model.ScheduleSegment{segment(v2, 0)}, EventIDs: []uint16{64864, 3089}}},
	}
	if err := m.UpsertSchedule(ctx, snapshot); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[uint16]bool{6839: false, 6840: false, 3089: true, 64864: true, 7000: true, 6835: true, 3088: true} {
		if got := stored(t, m, id); got != want {
			t.Errorf("event %d stored = %v, want %v", id, got, want)
		}
	}
	m.flushEvents()
	removed := map[int64]bool{}
	for _, event := range publisher.events {
		if event.isRemove {
			removed[event.removeID] = true
		}
	}
	if len(removed) != 2 || !removed[ProgramID(cancelKey.NetworkID, cancelKey.ServiceID, 6839)] || !removed[ProgramID(cancelKey.NetworkID, cancelKey.ServiceID, 6840)] {
		t.Fatalf("removed = %v", removed)
	}
}

func TestUpsertScheduleKeepsEventsTheSnapshotDoesNotSupersede(t *testing.T) {
	ctx := context.Background()
	m := newTestManager(t)
	actual := model.EITRevision{TableID: 0x50, Version: 1, Reception: 1}
	newer := model.EITRevision{TableID: 0x50, Version: 3, Reception: 3}
	other := model.EITRevision{Source: "other", TableID: 0x60, Version: 1, Reception: 4}
	for _, snapshot := range []model.ScheduleSnapshot{
		{Service: cancelKey, Revisions: []model.EITRevision{actual}, Events: []model.Event{scheduled(1, 15, 10, actual)}},
		{Service: cancelKey, Revisions: []model.EITRevision{newer}, Events: []model.Event{scheduled(2, 30, 10, newer)}},
	} {
		if err := m.UpsertSchedule(ctx, snapshot); err != nil {
			t.Fatal(err)
		}
	}

	// Other EIT does not replace actual EIT.
	if err := m.UpsertSchedule(ctx, model.ScheduleSnapshot{Service: cancelKey, Revisions: []model.EITRevision{other},
		Coverage: []model.ScheduleCoverage{{Segments: []model.ScheduleSegment{segment(other, 0)}, EventIDs: []uint16{99}}}}); err != nil {
		t.Fatal(err)
	}
	// A snapshot of a version older than the table's latest is stale.
	stale := model.EITRevision{TableID: 0x50, Version: 2, Reception: 2}
	if err := m.UpsertSchedule(ctx, model.ScheduleSnapshot{Service: cancelKey,
		Coverage: []model.ScheduleCoverage{{Segments: []model.ScheduleSegment{segment(stale, 0)}, EventIDs: []uint16{99}}}}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint16{1, 2} {
		if !stored(t, m, id) {
			t.Errorf("event %d removed", id)
		}
	}
}

// Issue #339: p/f renaming an event with an empty description replaces the
// scheduled description.
func TestPresentFollowingEmptyDescriptionReplacesSchedule(t *testing.T) {
	ctx := context.Background()
	m := newTestManager(t)
	revision := model.EITRevision{TableID: 0x50, Version: 1, Reception: 1}
	doc := scheduled(32663, 22*60, 30, revision)
	doc.Name, doc.Description = "documentary", "documentary description"
	if err := m.UpsertSchedule(ctx, model.ScheduleSnapshot{Service: cancelKey, Events: []model.Event{doc}}); err != nil {
		t.Fatal(err)
	}
	present := model.Event{Key: cancelKey, EventID: 32663, Name: "news", Language: "jpn", StartAt: doc.StartAt, EITPresent: true}
	if err := m.UpsertPresentFollowing(ctx, model.PresentFollowingSnapshot{Service: cancelKey, Events: []model.Event{present}}); err != nil {
		t.Fatal(err)
	}
	p, ok, err := m.Get(ctx, ProgramID(cancelKey.NetworkID, cancelKey.ServiceID, 32663))
	if err != nil || !ok {
		t.Fatalf("get = %v, %v", ok, err)
	}
	if p.Name != "news" || p.Description != "" {
		t.Fatalf("name = %q, description = %q", p.Name, p.Description)
	}

	// Events without a short event descriptor, such as remote ones, still
	// keep what is stored.
	if err := m.UpsertEvents(ctx, []model.Event{{Key: cancelKey, EventID: 32663, StartAt: doc.StartAt}}); err != nil {
		t.Fatal(err)
	}
	p, _, _ = m.Get(ctx, ProgramID(cancelKey.NetworkID, cancelKey.ServiceID, 32663))
	if p.Name != "news" || p.Language != "jpn" {
		t.Fatalf("name = %q, language = %q", p.Name, p.Language)
	}
}

func TestUpsertScheduleKeepsSuspendedAndOtherEITEvents(t *testing.T) {
	ctx := context.Background()
	m := newTestManager(t)
	v1 := model.EITRevision{TableID: 0x50, Version: 1, Reception: 1}
	if err := m.UpsertSchedule(ctx, model.ScheduleSnapshot{Service: cancelKey, Revisions: []model.EITRevision{v1}, Events: []model.Event{scheduled(1, 15, 10, v1)}}); err != nil {
		t.Fatal(err)
	}
	// Event 1 moves from present to following: suspended.
	present := scheduled(1, 15, 10, v1)
	present.EITRevision, present.EITPresent = nil, true
	following := present
	following.EITPresent, following.EITFollowing = false, true
	cutIn := model.Event{Key: cancelKey, EventID: 2, Name: "news", Language: "jpn", StartAt: testPtr(20 * minute), EITPresent: true}
	for _, events := range [][]model.Event{{present}, {cutIn, following}} {
		if err := m.UpsertPresentFollowing(ctx, model.PresentFollowingSnapshot{Service: cancelKey, Events: events}); err != nil {
			t.Fatal(err)
		}
	}
	// Event 3 came from other EIT in this process.
	other := model.EITRevision{Source: "other", TableID: 0x60, Version: 1, Reception: 2}
	if err := m.UpsertSchedule(ctx, model.ScheduleSnapshot{Service: cancelKey, Revisions: []model.EITRevision{other}, Events: []model.Event{scheduled(3, 40, 10, other)}}); err != nil {
		t.Fatal(err)
	}
	otherSource := model.EITRevision{Source: "another", TableID: 0x60, Version: 1, Reception: 3}
	v2 := model.EITRevision{TableID: 0x50, Version: 2, Reception: 4}
	for _, snapshot := range []model.ScheduleSnapshot{
		// Another source's other EIT does not replace event 3.
		{Service: cancelKey, Revisions: []model.EITRevision{otherSource},
			Coverage: []model.ScheduleCoverage{{Segments: []model.ScheduleSegment{segment(otherSource, 0)}, EventIDs: []uint16{2, 99}}}},
		// Actual EIT drops suspended event 1, which p/f still describes.
		{Service: cancelKey, Revisions: []model.EITRevision{v2},
			Coverage: []model.ScheduleCoverage{{Segments: []model.ScheduleSegment{segment(v2, 0)}, EventIDs: []uint16{2, 3}}}},
	} {
		if err := m.UpsertSchedule(ctx, snapshot); err != nil {
			t.Fatal(err)
		}
	}
	if p, _, _ := m.Get(ctx, ProgramID(cancelKey.NetworkID, cancelKey.ServiceID, 1)); p == nil || !p.EITSuspended {
		t.Fatalf("event 1 = %+v, want suspended", p)
	}
	for _, id := range []uint16{1, 3} {
		if !stored(t, m, id) {
			t.Errorf("event %d removed", id)
		}
	}
}
