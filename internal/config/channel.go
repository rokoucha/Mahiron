package config

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"slices"

	"sigs.k8s.io/yaml"
)

type ChannelsConfig []ChannelConfig

const (
	// TransportTS is a MPEG-2 TS channel (ISDB-T/S).
	TransportTS = "ts"
	// TransportTLV is an ISDB-S3 (MMT/TLV) channel.
	TransportTLV = "tlv"
)

type ChannelConfig struct {
	// https://github.com/Chinachu/Mirakurun/blob/61c4155d2535c56fbf6fd379c5e8aba779fd642b/api.d.ts#L320
	Name        string         `json:"name"`
	Type        string         `json:"type"`
	Channel     string         `json:"channel"`
	ServiceId   *uint32        `json:"serviceId,omitempty"`
	TsmfRelTs   *uint8         `json:"tsmfRelTs,omitempty"`
	CommandVars map[string]any `json:"commandVars,omitempty"`
	Transport   string         `json:"transport,omitempty"`
	IsDisabled  *bool          `json:"isDisabled,omitempty"`
	Satelite    *string        `json:"satelite,omitempty"`  // deprecated
	Satellite   *string        `json:"satellite,omitempty"` // deprecated
	Space       *uint8         `json:"space,omitempty"`     // deprecated
	Freq        *uint32        `json:"freq,omitempty"`      // deprecated
	Polarity    *string        `json:"polarity,omitempty"`  // deprecated

	// Mahiron extension
	Routes  []ChannelRouteConfig `json:"routes,omitempty"`
	Aliases []ChannelAlias       `json:"aliases,omitempty"`
}

// ChannelAlias is another type and channel API clients can use for a channel,
// such as the ones it had before it was renamed.
type ChannelAlias struct {
	Type    string `json:"type"`
	Channel string `json:"channel"`
}

type ChannelRouteConfig struct {
	Id          string         `json:"id,omitempty"`
	Remote      string         `json:"remote,omitempty"`
	Type        string         `json:"type"`
	Channel     string         `json:"channel"`
	ServiceId   *uint32        `json:"serviceId,omitempty"`
	TsmfRelTs   *uint8         `json:"tsmfRelTs,omitempty"`
	CommandVars map[string]any `json:"commandVars,omitempty"`
	Transport   string         `json:"transport,omitempty"` // the channel's when empty
	IsDisabled  *bool          `json:"isDisabled,omitempty"`
	Priority    *int           `json:"priority,omitempty"`
}

func IsChannelDisabled(channel ChannelConfig) bool {
	return channel.IsDisabled != nil && *channel.IsDisabled
}

// RouteTransport returns the format the route delivers.
func (c ChannelConfig) RouteTransport(route ChannelRouteConfig) string {
	return cmp.Or(route.Transport, c.Transport, TransportTS)
}

// Transports returns the formats of the enabled routes, in the order the
// routes are tried.
func (c ChannelConfig) Transports() []string {
	var transports []string
	for _, route := range c.EnabledRoutes() {
		if transport := c.RouteTransport(route); !slices.Contains(transports, transport) {
			transports = append(transports, transport)
		}
	}
	return transports
}

// SignalingTransport returns the format that services, EPG and logos are
// gathered from: TLV when the channel has it, since a converted TS may drop
// or rewrite signaling. It is "" when no route is enabled.
func (c ChannelConfig) SignalingTransport() string {
	transports := c.Transports()
	if slices.Contains(transports, TransportTLV) {
		return TransportTLV
	}
	if len(transports) == 0 {
		return ""
	}
	return transports[0]
}

func LoadAndParseChannelsConfig(filePath string) (ChannelsConfig, error) {
	file, err := os.ReadFile(filePath)
	if err != nil {
		return nil, err
	}

	var config ChannelsConfig
	err = yaml.UnmarshalStrict(file, &config)
	if err != nil {
		return nil, err
	}
	if len(config) == 0 {
		return nil, errors.New("at least one channel is required")
	}

	no := false

	for i, channel := range config {
		if channel.Name == "" {
			return nil, errors.New("channel name is required")
		}
		if channel.Type == "" {
			return nil, errors.New("channel type is required")
		}
		if channel.Channel == "" {
			return nil, errors.New("channel symbol is required")
		}
		if channel.TsmfRelTs != nil && *channel.TsmfRelTs > 0x0F {
			return nil, errors.New("tsmfRelTs must be between 0 and 15")
		}
		if channel.Transport == "" {
			config[i].Transport = TransportTS
		} else if channel.Transport != TransportTS && channel.Transport != TransportTLV {
			return nil, errors.New("transport must be ts or tlv")
		}
		if channel.CommandVars != nil && (channel.Satelite != nil ||
			channel.Satellite != nil ||
			channel.Space != nil ||
			channel.Freq != nil ||
			channel.Polarity != nil) {
			return nil, errors.New("commandVars cannot be used with satelite, satellite, space, freq, or polarity")
		}

		if channel.IsDisabled == nil {
			config[i].IsDisabled = &no
		}
		if channel.CommandVars == nil {
			config[i].CommandVars = make(map[string]any)
		}
		if channel.Satelite != nil {
			config[i].CommandVars["satellite"] = *channel.Satelite
			config[i].Satelite = nil
		}
		if channel.Satellite != nil {
			config[i].CommandVars["satellite"] = *channel.Satellite
			config[i].Satellite = nil
		}
		if channel.Space != nil {
			config[i].CommandVars["space"] = *channel.Space
			config[i].Space = nil
		}
		if channel.Freq != nil {
			config[i].CommandVars["freq"] = *channel.Freq
			config[i].Freq = nil
		}
		if channel.Polarity != nil {
			config[i].CommandVars["polarity"] = *channel.Polarity
			config[i].Polarity = nil
		}
		routes, err := normalizeRoutes(config[i])
		if err != nil {
			return nil, err
		}
		config[i].Routes = routes
		if config[i].Transport == TransportTLV && channel.TsmfRelTs != nil && *channel.TsmfRelTs != 0 {
			return nil, errors.New("tsmfRelTs requires ts transport")
		}
		for _, route := range routes {
			if route.Transport == TransportTLV && route.TsmfRelTs != nil && *route.TsmfRelTs != 0 {
				return nil, errors.New("route tsmfRelTs requires ts transport")
			}
		}
	}

	if err := validateAliases(config); err != nil {
		return nil, err
	}
	return config, nil
}

// validateAliases requires every alias to name one channel only. Disabled
// channels count too, so enabling one never takes an alias over. Entries that
// split a channel by serviceId may repeat its aliases.
func validateAliases(channels ChannelsConfig) error {
	owners := make(map[ChannelAlias]ChannelAlias)
	for _, channel := range channels {
		key := ChannelAlias{Type: channel.Type, Channel: channel.Channel}
		owners[key] = key
	}
	for _, channel := range channels {
		key := ChannelAlias{Type: channel.Type, Channel: channel.Channel}
		for _, alias := range channel.Aliases {
			if alias.Type == "" || alias.Channel == "" {
				return errors.New("alias type and channel are required")
			}
			if owner, ok := owners[alias]; ok && (owner != key || alias == key) {
				return fmt.Errorf("alias %s/%s of %s/%s is already used by %s/%s", alias.Type, alias.Channel, key.Type, key.Channel, owner.Type, owner.Channel)
			}
			owners[alias] = key
		}
	}
	return nil
}

// Find returns the enabled channel with the type and channel, or the one that
// has them as an alias.
func (c ChannelsConfig) Find(channelType, channel string) *ChannelConfig {
	for i := range c {
		if !IsChannelDisabled(c[i]) && c[i].Type == channelType && c[i].Channel == channel {
			return &c[i]
		}
	}
	for i := range c {
		if !IsChannelDisabled(c[i]) && slices.Contains(c[i].Aliases, ChannelAlias{Type: channelType, Channel: channel}) {
			// A channel split by serviceId is always its first entry.
			return c.Find(c[i].Type, c[i].Channel)
		}
	}
	return nil
}

// AliasesOf returns the aliases of a channel, collected from every enabled
// entry since a channel can be split by serviceId.
func (c ChannelsConfig) AliasesOf(channelType, channel string) []ChannelAlias {
	var aliases []ChannelAlias
	for _, entry := range c {
		if !IsChannelDisabled(entry) && entry.Type == channelType && entry.Channel == channel {
			aliases = append(aliases, entry.Aliases...)
		}
	}
	return aliases
}

func normalizeRoutes(channel ChannelConfig) ([]ChannelRouteConfig, error) {
	no := false
	routes := channel.Routes

	seen := make(map[string]struct{}, len(routes))
	for i := range routes {
		if routes[i].Type == "" {
			return nil, errors.New("route type is required")
		}
		if routes[i].Channel == "" {
			return nil, errors.New("route channel is required")
		}
		if routes[i].Id == "" {
			if routes[i].Remote != "" {
				routes[i].Id = routes[i].Remote + ":" + routes[i].Type + ":" + routes[i].Channel
			} else {
				routes[i].Id = routes[i].Type + ":" + routes[i].Channel
			}
		}
		if _, ok := seen[routes[i].Id]; ok {
			return nil, errors.New("duplicate route id")
		}
		seen[routes[i].Id] = struct{}{}
		if routes[i].TsmfRelTs != nil && *routes[i].TsmfRelTs > 0x0F {
			return nil, errors.New("route tsmfRelTs must be between 0 and 15")
		}
		routes[i].Transport = channel.RouteTransport(routes[i])
		if routes[i].Transport != TransportTS && routes[i].Transport != TransportTLV {
			return nil, errors.New("route transport must be ts or tlv")
		}
		if routes[i].CommandVars == nil {
			routes[i].CommandVars = make(map[string]any)
		}
		if routes[i].IsDisabled == nil {
			routes[i].IsDisabled = &no
		}
	}
	return routes, nil
}

func (c ChannelConfig) RouteChannelConfig(route ChannelRouteConfig) ChannelConfig {
	routeChannel := c
	routeChannel.Type = route.Type
	routeChannel.Channel = route.Channel
	routeChannel.ServiceId = route.ServiceId
	routeChannel.TsmfRelTs = route.TsmfRelTs
	routeChannel.CommandVars = route.CommandVars
	routeChannel.Transport = c.RouteTransport(route)
	routeChannel.IsDisabled = route.IsDisabled
	routeChannel.Routes = nil
	routeChannel.Aliases = nil
	return routeChannel
}

func (c ChannelConfig) RoutesOrDefault() []ChannelRouteConfig {
	if len(c.Routes) > 0 {
		return c.Routes
	}
	return []ChannelRouteConfig{
		{
			Id:          "default",
			Type:        c.Type,
			Channel:     c.Channel,
			ServiceId:   c.ServiceId,
			TsmfRelTs:   c.TsmfRelTs,
			CommandVars: c.CommandVars,
			Transport:   c.Transport,
			IsDisabled:  c.IsDisabled,
		},
	}
}

// EnabledRoutes returns the enabled routes in the order they are tried:
// ascending priority, keeping the configured order for equal priorities.
func (c ChannelConfig) EnabledRoutes() []ChannelRouteConfig {
	routes := c.RoutesOrDefault()
	enabled := make([]ChannelRouteConfig, 0, len(routes))
	for _, route := range routes {
		if route.IsDisabled != nil && *route.IsDisabled {
			continue
		}
		enabled = append(enabled, route)
	}
	slices.SortStableFunc(enabled, func(a, b ChannelRouteConfig) int {
		return cmp.Compare(ptrOrZero(a.Priority), ptrOrZero(b.Priority))
	})
	return enabled
}

// StoredEPGRemote returns the remote whose stored programs are the EPG of
// the channel, or "" when the channel collects EIT itself. That is the case
// for disabled channels, channels with a TLV route and whenever a local route
// may serve the channel. With several remote routes the first route tried
// wins.
func (c ChannelConfig) StoredEPGRemote() string {
	if IsChannelDisabled(c) || c.SignalingTransport() == TransportTLV {
		return ""
	}
	routes := c.EnabledRoutes()
	if len(routes) == 0 || slices.ContainsFunc(routes, func(route ChannelRouteConfig) bool { return route.Remote == "" }) {
		return ""
	}
	return routes[0].Remote
}

func ptrOrZero[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}
