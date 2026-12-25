package program

import (
	"context"
	"time"

	"github.com/21S1298001/mahiron/internal/model"
)

func (m *Manager) UpsertPresentFollowing(ctx context.Context, snapshot model.PresentFollowingSnapshot) error {
	if ok, err := m.accepts(ctx, snapshot.Service); err != nil || !ok {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	programs := make([]*Program, 0, len(snapshot.Events))
	for _, event := range snapshot.Events {
		programs = append(programs, FromEvent(event))
	}
	return m.upsertPrograms(ctx, programs, &snapshot, nil)
}

func (m *Manager) reconcilePresentFollowing(ctx context.Context, programs []*Program, snapshot *model.PresentFollowingSnapshot) ([]*Program, map[int64]bool, error) {
	stored, err := m.store.List(ctx, Query{NetworkID: &snapshot.Service.NetworkID, ServiceID: &snapshot.Service.ServiceID})
	if err != nil {
		return nil, nil, err
	}
	current := make(map[int64]bool, len(programs))
	for _, p := range programs {
		current[p.ID] = true
	}
	retired := make(map[int64]bool)
	for _, p := range stored {
		if current[p.ID] {
			continue
		}
		// Reconsider unlabelled orphans too: a following event can disappear
		// before we ever observe it as present (TR-B14 19.3 cancellation grace).
		overdue := snapshot.ObservedAt > 0 && p.StartAt != nil &&
			*p.StartAt < snapshot.ObservedAt-int64(3*time.Hour/time.Millisecond)
		if p.DurationOrZero() <= 0 && (p.EITPresent || p.EITSuspended || overdue) {
			retired[p.ID] = true
			continue
		}
		if !p.EITPresent && !p.EITFollowing {
			continue
		}
		p.EITPresent = false
		p.EITFollowing = false
		p.EITSuspended = false
		programs = append(programs, p)
	}
	return programs, retired, nil
}
