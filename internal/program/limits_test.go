package program

import (
	"context"
	"testing"
	"time"

	"github.com/21S1298001/mahiron/internal/model"
)

var limitedKey = model.ServiceKey{NetworkID: 1, StreamID: 2, ServiceID: 3}

func newLimitedManager(t *testing.T) *Manager {
	t.Helper()
	m := newTestManager(t)
	m.LimitToServices(func(_ context.Context, networkID, serviceID uint16) (bool, error) {
		return networkID == limitedKey.NetworkID && serviceID == limitedKey.ServiceID, nil
	})
	return m
}

func limitedEvent(id uint16, start time.Time, duration time.Duration) model.Event {
	return model.Event{Key: limitedKey, EventID: id, StartAt: testPtr(start.UnixMilli()), DurationMS: testPtr(int(duration.Milliseconds()))}
}

// fillService stores n one-minute programs, IDs 1 to n, one minute apart.
func fillService(t *testing.T, m *Manager, n int, start time.Time) {
	t.Helper()
	programs := make([]*Program, n)
	for i := range programs {
		programs[i] = FromEvent(limitedEvent(uint16(i+1), start.Add(time.Duration(i)*time.Minute), time.Minute))
	}
	if err := m.store.UpsertAll(t.Context(), programs); err != nil {
		t.Fatal(err)
	}
}

func hasEvent(t *testing.T, m *Manager, id uint16) bool {
	t.Helper()
	_, ok, err := m.Get(t.Context(), model.ProgramID(limitedKey, id))
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func wantCount(t *testing.T, m *Manager, want int) {
	t.Helper()
	if got, err := m.Count(t.Context()); err != nil || got != want {
		t.Fatalf("programs = %d, %v, want %d", got, err, want)
	}
}

func TestLimitsRefuseUnknownServices(t *testing.T) {
	m := newLimitedManager(t)
	unknown := limitedEvent(1, time.Now(), time.Hour)
	unknown.Key.ServiceID++
	if err := m.UpsertEvents(t.Context(), []model.Event{unknown, limitedEvent(1, time.Now(), time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if err := m.UpsertPresentFollowing(t.Context(), model.PresentFollowingSnapshot{Service: unknown.Key, Events: []model.Event{unknown}}); err != nil {
		t.Fatal(err)
	}
	if err := m.UpsertSchedule(t.Context(), model.ScheduleSnapshot{Service: unknown.Key, Revisions: []model.EITRevision{{TableID: 0x50}}, Events: []model.Event{unknown}}); err != nil {
		t.Fatal(err)
	}
	wantCount(t, m, 1)
	if len(m.eitTables) != 0 || !hasEvent(t, m, 1) {
		t.Fatalf("tables = %v", m.eitTables)
	}
}

func TestLimitsRefuseProgramsTooFarAhead(t *testing.T) {
	m := newLimitedManager(t)
	now := time.Now()
	if err := m.UpsertEvents(t.Context(), []model.Event{
		limitedEvent(1, now.Add(maxAhead-time.Hour), time.Hour),
		limitedEvent(2, now.Add(maxAhead+time.Hour), time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	wantCount(t, m, 1)

	// The present event stays although its new time is refused.
	present := limitedEvent(3, now, 0)
	present.DurationMS, present.EITPresent = nil, true
	if err := m.UpsertEvents(t.Context(), []model.Event{present}); err != nil {
		t.Fatal(err)
	}
	present.StartAt = testPtr(now.Add(2 * maxAhead).UnixMilli())
	if err := m.UpsertPresentFollowing(t.Context(), model.PresentFollowingSnapshot{Service: limitedKey, ObservedAt: now.UnixMilli(), Events: []model.Event{present}}); err != nil {
		t.Fatal(err)
	}
	if !hasEvent(t, m, 3) {
		t.Fatal("present event was retired")
	}
}

func TestLimitsKeepNearestPrograms(t *testing.T) {
	publisher := &fakeProgramEventPublisher{}
	m := newLimitedManager(t)
	m.events = publisher
	now := time.Now()
	fillService(t, m, maxServicePrograms, now.Add(time.Hour))
	last := uint16(maxServicePrograms)
	m.eit = map[int64]eitState{model.ProgramID(limitedKey, last): {}}

	near := limitedEvent(10000, now.Add(-time.Minute), 90*time.Second)
	far := limitedEvent(10001, now.Add(20*24*time.Hour), time.Minute)
	if err := m.UpsertEvents(t.Context(), []model.Event{near, far}); err != nil {
		t.Fatal(err)
	}
	wantCount(t, m, maxServicePrograms)
	if !hasEvent(t, m, near.EventID) || hasEvent(t, m, far.EventID) || hasEvent(t, m, last) {
		t.Fatal("the farthest programs were not the ones dropped")
	}
	if len(m.eit) != 0 {
		t.Fatalf("reception state kept: %v", m.eit)
	}
	m.flushEvents()
	if len(publisher.events) != 2 {
		t.Fatalf("events = %+v, want one create and one remove", publisher.events)
	}
}

func TestLimitsDropEndedProgramsFirst(t *testing.T) {
	m := newLimitedManager(t)
	now := time.Now()
	fillService(t, m, maxServicePrograms, now.Add(-maxServicePrograms*time.Minute-recentlyEnded/2))
	if err := m.UpsertEvents(t.Context(), []model.Event{limitedEvent(10000, now.Add(7*24*time.Hour), time.Hour)}); err != nil {
		t.Fatal(err)
	}
	// Only the last 12 hours of the stored history count as current.
	wantCount(t, m, maxServicePrograms+1)

	m = newLimitedManager(t)
	programs := make([]*Program, maxServicePrograms)
	for i := range programs {
		programs[i] = FromEvent(limitedEvent(uint16(i+1), now.Add(-12*time.Hour+time.Duration(i)*time.Second), time.Second))
	}
	if err := m.store.UpsertAll(t.Context(), programs); err != nil {
		t.Fatal(err)
	}
	if err := m.UpsertEvents(t.Context(), []model.Event{limitedEvent(10000, now.Add(7*24*time.Hour), time.Hour)}); err != nil {
		t.Fatal(err)
	}
	wantCount(t, m, maxServicePrograms)
	if !hasEvent(t, m, 10000) {
		t.Fatal("ended programs displaced one ahead")
	}
}

func TestLimitsCoverProgramsMovedToThePast(t *testing.T) {
	m := newLimitedManager(t)
	now := time.Now()
	fillService(t, m, maxServicePrograms, now)
	past := now.Add(-3 * recentlyEnded)
	// Moving programs out of the current ones must not make room for more.
	if err := m.UpsertEvents(t.Context(), []model.Event{limitedEvent(1, past, time.Minute), limitedEvent(20000, past.Add(time.Hour), time.Minute)}); err != nil {
		t.Fatal(err)
	}
	wantCount(t, m, maxServicePrograms)
	p, _, err := m.Get(t.Context(), model.ProgramID(limitedKey, 1))
	if err != nil || p == nil || *p.StartAt != now.UnixMilli() {
		t.Fatalf("program = %+v, %v", p, err)
	}
}

func TestLimitsApplyToRemoteListAndCleanup(t *testing.T) {
	m := newLimitedManager(t)
	now := time.Now()
	programs := []*Program{FromEvent(limitedEvent(60000, now.Add(2*maxAhead), time.Minute))}
	for i := range maxServicePrograms + 5 {
		programs = append(programs, FromEvent(limitedEvent(uint16(i+1), now.Add(time.Duration(i)*time.Minute), time.Minute)))
	}
	if err := m.ReplaceServicePrograms(t.Context(), limitedKey.NetworkID, limitedKey.ServiceID, now.UnixMilli(), programs); err != nil {
		t.Fatal(err)
	}
	wantCount(t, m, maxServicePrograms)
	if hasEvent(t, m, 60000) || hasEvent(t, m, maxServicePrograms+1) || !hasEvent(t, m, maxServicePrograms) {
		t.Fatal("wrong programs kept")
	}

	if err := m.store.UpsertAll(t.Context(), programs[:1]); err != nil {
		t.Fatal(err)
	}
	m.clockAgrees = false
	if err := m.DeleteExpired(t.Context(), now, 0); err != nil {
		t.Fatal(err)
	}
	if !hasEvent(t, m, 60000) {
		t.Fatal("cleanup trusted a clock no broadcast confirmed")
	}
	if err := m.UpsertEvents(t.Context(), []model.Event{limitedEvent(1, now, time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if err := m.DeleteExpired(t.Context(), now, 0); err != nil {
		t.Fatal(err)
	}
	if hasEvent(t, m, 60000) || !hasEvent(t, m, 1) {
		t.Fatal("cleanup did not delete only the program too far ahead")
	}
}
