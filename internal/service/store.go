package service

import (
	"context"

	"github.com/21S1298001/mahiron/internal/model"
)

type Store interface {
	List(ctx context.Context) ([]*Service, error)
	Count(ctx context.Context) (int, error)
	GetByID(ctx context.Context, id string) (*Service, error)
	GetByItemID(ctx context.Context, itemID int64) (*Service, error)
	GetByNetworkServiceID(ctx context.Context, networkID, serviceID uint16) (*Service, error)
	GetByChannel(ctx context.Context, channelType, channelId string) ([]*Service, error)
	GetByChannelAndID(ctx context.Context, channelType, channelId string, id string, itemID int64) (*Service, error)
	GetByTriplet(ctx context.Context, networkID, transportStreamID, serviceID uint16) (*Service, error)
	GetLogoByServiceItemID(ctx context.Context, itemID int64) ([]byte, error)
	ListCommonDataAnnouncements(ctx context.Context) ([]CommonDataAnnouncement, error)
	UpsertCommonDataAnnouncement(ctx context.Context, announcement CommonDataAnnouncement) error
	EPGSummary(ctx context.Context, staleAfter int64, now int64) (stale, failed int, lastSuccess *int64, err error)
	ReplaceChannelServices(ctx context.Context, channelType, channelId string, services []*Service) error
	// MoveServices reassigns the services of one channel to another.
	MoveServices(ctx context.Context, from, to ChannelKey) error
	PruneChannels(ctx context.Context, active []ChannelKey) error
	SetEPGAttempt(ctx context.Context, networkID, serviceID uint16, attemptedAt int64, lastError string) error
	SetEPGSuccess(ctx context.Context, networkID, serviceID uint16, succeededAt int64) error
	SetEPGReception(context.Context, uint16, uint16, EPGReception) error
	UpdateServiceLogoMetadata(ctx context.Context, networkID, transportStreamID, serviceID uint16, logoID, logoVersion, downloadDataID int64) (bool, error)
	// Logo writes use key as the service identity; image supplies logo metadata
	// and PNG bytes only. Its NetworkID, Services and Deleted fields are ignored.
	DeleteLogo(ctx context.Context, key model.ServiceKey, image model.Logo) error
	UpsertLogo(ctx context.Context, key model.ServiceKey, image model.Logo, updatedAt int64) error
	UpsertUnversionedLogo(ctx context.Context, key model.ServiceKey, image model.Logo, updatedAt int64) (bool, error)
}

type ChannelKey struct {
	Type string
	ID   string
}
