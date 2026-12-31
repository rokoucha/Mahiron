package api

import (
	"slices"

	"github.com/21S1298001/mahiron/internal/config"
	apigen "github.com/21S1298001/mahiron/internal/web/api/gen"
)

// hasTransport reports whether the channel exists and can be received in the
// requested format, or at all when none is requested.
func hasTransport(channel *config.ChannelConfig, transport apigen.OptStreamTransport) bool {
	if channel == nil {
		return false
	}
	value, ok := transport.Get()
	return !ok || slices.Contains(channel.Transports(), string(value))
}

func shouldDecode(decode apigen.OptInt) bool {
	value, ok := decode.Get()
	if !ok {
		return true
	}
	return value != 0
}

func shouldAllowCache(allowCache apigen.OptInt) bool {
	value, ok := allowCache.Get()
	if !ok {
		return true
	}
	return value != 0
}
