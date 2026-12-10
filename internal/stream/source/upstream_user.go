package source

import (
	"context"
	"errors"

	"github.com/21S1298001/mahiron/internal/util"
)

// UpstreamUser identifies the tuner user a remote server assigned to one
// upstream stream connection.
type UpstreamUser struct {
	ID     string
	Server string
}

type upstreamUserReporter func(UpstreamUser)

var upstreamUserReporterContextKey util.ContextKey[upstreamUserReporter]

// WithUpstreamUserReporter receives the upstream tuner user reported by
// ReportUpstreamUser for streams opened with ctx.
func WithUpstreamUserReporter(ctx context.Context, report func(UpstreamUser)) context.Context {
	return util.ContextWith(ctx, upstreamUserReporterContextKey, upstreamUserReporter(report))
}

// ReportUpstreamUser lets a remote client hand the upstream's tuner user to
// the input that opened the connection, while the stream keeps running.
func ReportUpstreamUser(ctx context.Context, user UpstreamUser) {
	if report, ok := util.ContextGet(ctx, upstreamUserReporterContextKey); ok && report != nil {
		report(user)
	}
}

// UpstreamPrioritySetter is an optional RemoteClient extension that changes
// the priority of an upstream tuner user without reopening its stream.
type UpstreamPrioritySetter interface {
	SetUpstreamUserPriority(ctx context.Context, user UpstreamUser, priority int) error
}

// ErrUpstreamPriorityUnsupported reports that the upstream cannot change the
// priority of this connection's user: it is not a server with the API, or the
// user is already gone. The caller stops trying for that connection.
var ErrUpstreamPriorityUnsupported = errors.New("upstream does not support changing tuner user priority")
