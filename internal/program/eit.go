package program

import (
	"context"
	"github.com/21S1298001/mahiron/internal/model"
)

type eitState struct {
	revision model.EITRevision
	endAt    int64
}

type eitTable struct {
	service model.ServiceKey
	source  string
	tableID uint8
}

func tableOf(service model.ServiceKey, revision model.EITRevision) eitTable {
	source := revision.Source
	if !revision.Other() {
		source = ""
	}
	return eitTable{service: service, source: source, tableID: revision.TableID}
}

func (m *Manager) acceptEIT(p *Program, tables map[eitTable]model.EITRevision, existing *Program) bool {
	if p.EITRevision == nil {
		return true
	}
	if latest, ok := tables[tableOf(p.Key, *p.EITRevision)]; ok && !p.EITRevision.PreferTo(latest) {
		return false
	}
	if previous, ok := m.eit[p.ID]; ok {
		return p.EITRevision.PreferTo(previous.revision)
	}
	if existing != nil {
		if existing.EITRevision != nil {
			return p.EITRevision.PreferTo(*existing.EITRevision)
		}
		if p.EITRevision.Other() {
			return false
		}
	}
	return true
}

func (m *Manager) acceptExtended(p *Program, tables map[eitTable]model.EITRevision, existing *Program) bool {
	revision := p.EITExtendedRevision
	if latest, ok := tables[tableOf(p.Key, *revision)]; ok && !revision.PreferTo(latest) {
		return false
	}
	if previous, ok := m.eitExtended[p.ID]; ok {
		return revision.PreferTo(previous.revision)
	}
	if existing != nil {
		if existing.EITExtendedRevision != nil {
			return revision.PreferTo(*existing.EITExtendedRevision)
		}
		if len(existing.Extended) > 0 && revision.Other() {
			return false
		}
	}
	return true
}

// Provenance only orders in-flight writes. It is process-local: a restart
// discards both the buffered snapshots and these reception generations.
func (m *Manager) recordEIT(programs map[int64]*Program) {
	if m.eit == nil || len(m.eit) >= maxEITStates {
		m.eit = make(map[int64]eitState)
	}
	if m.eitExtended == nil || len(m.eitExtended) >= maxEITStates {
		m.eitExtended = make(map[int64]eitState)
	}
	if m.eitTables == nil || len(m.eitTables) >= maxEITStates {
		m.eitTables = make(map[eitTable]model.EITRevision)
	}
	for id, p := range programs {
		for kind, revision := range []*model.EITRevision{p.EITRevision, p.EITExtendedRevision} {
			if revision == nil {
				continue
			}
			states := m.eit
			if kind == 1 {
				states = m.eitExtended
			}
			previous, ok := states[id]
			if ok && previous.revision.PreferTo(*revision) && previous.revision.Reception > revision.Reception {
				continue
			}
			states[id] = eitState{revision: *revision, endAt: p.StartAtOrZero() + int64(p.DurationOrZero())}
			key := tableOf(p.Key, *revision)
			if latest, ok := m.eitTables[key]; !ok || revision.Reception > latest.Reception {
				m.eitTables[key] = *revision
			}
		}
	}
}

func (m *Manager) UpsertSchedule(ctx context.Context, snapshot model.ScheduleSnapshot) error {
	if ok, err := m.accepts(ctx, snapshot.Service); err != nil || !ok {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.eitTables == nil || len(m.eitTables) >= maxEITStates {
		m.eitTables = make(map[eitTable]model.EITRevision)
	}
	for _, revision := range snapshot.Revisions {
		source := revision.Source
		if !revision.Other() {
			source = ""
		}
		key := eitTable{service: snapshot.Service, source: source, tableID: revision.TableID}
		if previous, ok := m.eitTables[key]; !ok || revision.Reception > previous.Reception {
			m.eitTables[key] = revision
		}
	}
	cancelled, err := m.scheduleCancellations(ctx, snapshot)
	if err != nil {
		return err
	}
	programs := make([]*Program, 0, len(snapshot.Events))
	for i := range snapshot.Events {
		p := FromEvent(snapshot.Events[i])
		// Sections of an older version may still list a cancelled event.
		if !cancelled[p.ID] {
			programs = append(programs, p)
		}
	}
	return m.upsertPrograms(ctx, programs, nil, cancelled)
}

// scheduleCancellations finds the stored events that a schedule group
// received in full no longer lists, in the segments they start in: a
// segment carries every event that starts in it (TR-B14 4.13.15), and an
// event not described 3 hours after its start is cancelled (4.19.3).
// Ended events stay listed until their whole segment elapses (4.13.16), so
// this keeps the history. Events on the p/f tables, which take precedence
// (4.19.4), events only p/f described, and events the snapshot's revision
// does not supersede are kept.
func (m *Manager) scheduleCancellations(ctx context.Context, snapshot model.ScheduleSnapshot) (map[int64]bool, error) {
	cancelled := make(map[int64]bool)
	for _, coverage := range snapshot.Coverage {
		listed := make(map[uint16]bool, len(coverage.EventIDs))
		for _, id := range coverage.EventIDs {
			listed[id] = true
		}
		var segments []model.ScheduleSegment
		for _, segment := range coverage.Segments {
			// A newer version of the table already replaced this snapshot.
			if latest, ok := m.eitTables[tableOf(snapshot.Service, segment.Revision)]; ok && latest.Reception > segment.Revision.Reception {
				continue
			}
			segments = append(segments, segment)
		}
		if len(segments) == 0 {
			continue
		}
		first, last := segments[0].StartAt, segments[0].EndAt-1
		for _, segment := range segments[1:] {
			first, last = min(first, segment.StartAt), max(last, segment.EndAt-1)
		}
		stored, err := m.store.List(ctx, Query{NetworkID: &snapshot.Service.NetworkID, ServiceID: &snapshot.Service.ServiceID, StartAt: &first, EndAt: &last})
		if err != nil {
			return nil, err
		}
		for _, p := range stored {
			if p.StartAt == nil || listed[p.EventID] || p.EITPresent || p.EITFollowing {
				continue
			}
			previous := p.EITRevision
			if state, ok := m.eit[p.ID]; ok {
				previous = &state.revision
			}
			if previous == nil {
				continue
			}
			for _, segment := range segments {
				if segment.StartAt <= *p.StartAt && *p.StartAt < segment.EndAt {
					if segment.Revision.PreferTo(*previous) {
						cancelled[p.ID] = true
					}
					break
				}
			}
		}
	}
	return cancelled, nil
}

func preferPending(previous, incoming *Program) *Program {
	if previous == nil {
		return incoming
	}
	preferred := *incoming
	if previous.EITRevision != nil && incoming.EITRevision != nil && !incoming.EITRevision.PreferTo(*previous.EITRevision) {
		preferred = *previous
	}
	extended := incoming
	if previous.EITExtendedRevision != nil && (incoming.EITExtendedRevision == nil || !incoming.EITExtendedRevision.PreferTo(*previous.EITExtendedRevision)) {
		extended = previous
	}
	if extended.EITExtendedRevision != nil {
		preferred.Extended = extended.Extended
		preferred.EITExtendedRevision = extended.EITExtendedRevision
	}
	return &preferred
}
