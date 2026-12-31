package tuner

import (
	"sort"
	"time"

	"github.com/21S1298001/mahiron/internal/agent"
	"github.com/21S1298001/mahiron/internal/config"
)

type SourceKind string

const (
	SourceKindUnsupported SourceKind = ""
	SourceKindCommand     SourceKind = "command"
	SourceKindDVB         SourceKind = "dvb"
	SourceKindAgent       SourceKind = "agent"
)

type Tuner struct {
	config *config.TunerConfig
	agents *agent.Hub
}

func NewTuner(config *config.TunerConfig) *Tuner {
	return &Tuner{
		config: config,
	}
}

func (t *Tuner) Name() string {
	return t.config.Name
}

func (t *Tuner) Groups() []string {
	groups := map[string]struct{}{}
	for _, group := range t.config.Types {
		groups[group] = struct{}{}
	}

	groupList := make([]string, 0, len(groups))
	for group := range groups {
		groupList = append(groupList, group)
	}
	sort.Strings(groupList)
	return groupList
}

func (t *Tuner) IsDisabled() bool {
	return t.config.IsDisabled
}

func (t *Tuner) Command() string {
	return t.config.Command
}

func (t *Tuner) SourceKind() SourceKind {
	switch {
	case t.config.Agent != nil:
		return SourceKindAgent
	case t.config.DvbDevicePath != "":
		return SourceKindDVB
	case t.config.Command != "":
		return SourceKindCommand
	default:
		return SourceKindUnsupported
	}
}

func (t *Tuner) Usable() bool {
	switch t.SourceKind() {
	case SourceKindCommand, SourceKindDVB, SourceKindAgent:
		return true
	default:
		return false
	}
}

func (t *Tuner) Available() bool {
	return t.config.Agent == nil || t.agents.Available(t.config.Agent.Name, t.Name())
}

func (t *Tuner) DecoderCommand() string {
	return t.config.Decoder
}

// B61DecoderCommand returns the external ACAS (STD-B61) descrambler command
// used for TLV channels. Empty means descrambled TLV is unavailable.
func (t *Tuner) B61DecoderCommand() string {
	return t.config.B61Decoder
}

func (t *Tuner) NewDevice(channel *config.ChannelConfig) Device {
	startupRetry := StartupRetryConfig{
		Max:     t.config.StartupRetryMax,
		Timeout: time.Duration(t.config.StartupTimeout) * time.Millisecond,
		Delay:   time.Duration(t.config.StartupRetryDelay) * time.Millisecond,
	}
	switch t.SourceKind() {
	case SourceKindAgent:
		if t.agents == nil {
			return nil
		}
		r := agent.Request{Tuner: t.Name(), Command: replaceCommandTemplate(t.config.Agent.Command, channel), DVBDevicePath: t.config.Agent.DvbDevicePath, Transport: config.TransportTS, Decoder: t.config.Agent.Decoder, RetryMax: t.config.StartupRetryMax, TimeoutMS: t.config.StartupTimeout, RetryDelayMS: t.config.StartupRetryDelay}
		if channel != nil {
			if channel.Transport == config.TransportTLV {
				r.Transport = config.TransportTLV
				r.Decoder = t.config.Agent.B61Decoder
			}
			if channel.TsmfRelTs != nil {
				r.RelativeTS = *channel.TsmfRelTs
			}
		}
		return t.agents.NewDevice(t.config.Agent.Name, r)
	case SourceKindDVB:
		return NewDVBDevice(channel, t.config.Command, t.config.DvbDevicePath, startupRetry)
	case SourceKindCommand:
		return NewCommandDevice(channel, t.config.Command, startupRetry)
	default:
		return nil
	}
}
