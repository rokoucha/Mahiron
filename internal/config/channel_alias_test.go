package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestChannelAliasValidation(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		valid      bool
	}{
		{"alias", "- {name: a, type: CATV, channel: '43', aliases: [{type: EXT1, channel: '43'}]}", true},
		{"repeated by serviceId entries", "- {name: a, type: CATV, channel: '38', serviceId: 1, aliases: [{type: EXT1, channel: '38'}]}\n- {name: b, type: CATV, channel: '38', serviceId: 2, aliases: [{type: EXT1, channel: '38'}]}", true},
		{"missing type", "- {name: a, type: CATV, channel: '43', aliases: [{channel: '43'}]}", false},
		{"missing channel", "- {name: a, type: CATV, channel: '43', aliases: [{type: EXT1}]}", false},
		{"own name", "- {name: a, type: CATV, channel: '43', aliases: [{type: CATV, channel: '43'}]}", false},
		{"another channel", "- {name: a, type: CATV, channel: '43', aliases: [{type: EXT1, channel: '43'}]}\n- {name: b, type: EXT1, channel: '43'}", false},
		{"disabled channel", "- {name: a, type: CATV, channel: '43', aliases: [{type: EXT1, channel: '43'}]}\n- {name: b, type: EXT1, channel: '43', isDisabled: true}", false},
		{"another alias", "- {name: a, type: CATV, channel: '43', aliases: [{type: EXT1, channel: '1'}]}\n- {name: b, type: CATV, channel: '44', aliases: [{type: EXT1, channel: '1'}]}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "channels.yml")
			if err := os.WriteFile(path, []byte(tc.data+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadAndParseChannelsConfig(path); (err == nil) != tc.valid {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
		})
	}
}

func TestChannelsConfigFind(t *testing.T) {
	yes := true
	channels := ChannelsConfig{
		{Name: "off", Type: "CATV", Channel: "42", IsDisabled: &yes, Aliases: []ChannelAlias{{Type: "EXT1", Channel: "42"}}},
		{Name: "on", Type: "CATV", Channel: "43"},
		{Name: "split", Type: "CATV", Channel: "43", Aliases: []ChannelAlias{{Type: "EXT1", Channel: "43"}}},
	}
	for _, typ := range []string{"CATV", "EXT1"} {
		if got := channels.Find(typ, "43"); got == nil || got.Name != "on" {
			t.Fatalf("Find(%s, 43) = %#v", typ, got)
		}
		if got := channels.Find(typ, "42"); got != nil {
			t.Fatalf("Find(%s, 42) = %#v, want nil for a disabled channel", typ, got)
		}
	}
}
