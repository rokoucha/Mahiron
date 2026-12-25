package program

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/21S1298001/mahiron/internal/model"
)

// Broadcasts are not authenticated, so the stream picks every service, event
// ID and time. These limits are far above a real schedule, which covers 8
// days, and only keep forged events from filling the database and memory.
const (
	// maxAhead is how far ahead a program may start.
	maxAhead = 35 * 24 * time.Hour
	// maxServicePrograms bounds the current programs of a service: those that
	// ended less than recentlyEnded ago or have no known duration. Eight days
	// of 5-minute programs are 2304.
	maxServicePrograms = 3000
	recentlyEnded      = 24 * time.Hour
	// maxEITStates bounds each reception order map. Dropping one under such a
	// flood may let a snapshot still in flight restore an older time.
	maxEITStates = 1 << 18
)

type serviceID [2]uint16

func serviceOf(p *Program) serviceID { return serviceID{p.Key.NetworkID, p.Key.ServiceID} }

// LimitToServices makes the manager store programs only for the services
// known reports, and applies the limits above.
func (m *Manager) LimitToServices(known func(ctx context.Context, networkID, serviceID uint16) (bool, error)) {
	m.known = known
}

func (m *Manager) accepts(ctx context.Context, key model.ServiceKey) (bool, error) {
	if m.known == nil {
		return true, nil
	}
	return m.known(ctx, key.NetworkID, key.ServiceID)
}

func (m *Manager) dropUnknownServices(ctx context.Context, programs []*Program) ([]*Program, error) {
	if m.known == nil {
		return programs, nil
	}
	accepted := make(map[serviceID]bool)
	kept := make([]*Program, 0, len(programs))
	for _, p := range programs {
		if p == nil {
			continue
		}
		ok, seen := accepted[serviceOf(p)]
		if !seen {
			var err error
			if ok, err = m.accepts(ctx, p.Key); err != nil {
				return nil, err
			}
			accepted[serviceOf(p)] = ok
		}
		if ok {
			kept = append(kept, p)
		}
	}
	return kept, nil
}

func (m *Manager) dropTooFarAhead(programs []*Program, now time.Time) []*Program {
	if m.known == nil {
		return programs
	}
	limit := now.Add(maxAhead).UnixMilli()
	kept := make([]*Program, 0, len(programs))
	for _, p := range programs {
		if p != nil && p.StartAtOrZero() <= limit {
			kept = append(kept, p)
			m.clockAgrees = m.clockAgrees || p.StartAt != nil && isCurrent(p, now)
		}
	}
	return kept
}

func isCurrent(p *Program, now time.Time) bool {
	return p.DurationOrZero() <= 0 || p.StartAtOrZero()+int64(p.DurationOrZero()) >= now.Add(-recentlyEnded).UnixMilli()
}

// excessPrograms returns the current programs of one service beyond
// maxServicePrograms: first the ended ones and those without a usable time,
// then the ones farthest ahead, so that forged events in either direction do
// not displace the real schedule. The ones on the p/f tables stay.
func excessPrograms(programs []*Program, now time.Time) []*Program {
	var current []*Program
	for _, p := range programs {
		if p != nil && isCurrent(p, now) {
			current = append(current, p)
		}
	}
	excess := len(current) - maxServicePrograms
	if excess <= 0 {
		return nil
	}
	longAgo := now.Add(-recentlyEnded).UnixMilli()
	distance := func(p *Program) int64 {
		switch {
		case p.EITPresent || p.EITFollowing:
			return math.MinInt64
		case p.StartAt == nil,
			p.DurationOrZero() <= 0 && *p.StartAt < longAgo,
			p.DurationOrZero() > 0 && *p.StartAt+int64(p.DurationOrZero()) < now.UnixMilli():
			return math.MaxInt64
		}
		return *p.StartAt
	}
	slices.SortFunc(current, func(a, b *Program) int {
		da, db := distance(a), distance(b)
		switch {
		case da > db:
			return -1
		case da < db:
			return 1
		}
		return int(b.EventID) - int(a.EventID)
	})
	return current[:excess]
}

// deleteTooFarAhead removes stored programs that dropTooFarAhead would refuse.
// A host clock that is far behind would make the whole database look too far
// ahead, so it waits until a received program fits the clock.
func (m *Manager) deleteTooFarAhead(ctx context.Context, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.known == nil || !m.clockAgrees {
		return nil
	}
	limit := now.Add(maxAhead).UnixMilli()
	var ids []int64
	if err := m.store.ListFunc(ctx, Query{StartAt: &limit}, func(p *Program) error {
		if p.StartAtOrZero() > limit {
			ids = append(ids, p.ID)
		}
		return nil
	}); err != nil {
		return err
	}
	// ListByIDs binds one variable per ID.
	for chunk := range slices.Chunk(ids, 1000) {
		if err := m.removePrograms(ctx, chunk); err != nil {
			return err
		}
	}
	return nil
}
