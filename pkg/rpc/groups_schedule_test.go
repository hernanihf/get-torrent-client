package rpc

import (
	"testing"

	"github.com/hernanihf/get-torrent-client/pkg/engine"
)

func TestRPCGroupAndLabels(t *testing.T) {
	eng := engine.NewEngine(t.TempDir(), 0)
	eng.ConfigDir = t.TempDir()
	s := NewServer("test-session", eng)

	// 1. Create a bandwidth group via group-set
	res := s.dispatch(Request{
		Method: "group-set",
		Arguments: map[string]any{
			"name":                     "throttled",
			"honorsSessionLimits":      false,
			"speed-limit-down-enabled": true,
			"speed-limit-down":         float64(500),
			"speed-limit-up-enabled":   true,
			"speed-limit-up":           float64(100),
		},
	})
	if res.Result != "success" {
		t.Fatalf("group-set failed: %s", res.Result)
	}

	// 2. Query group-get
	res = s.dispatch(Request{
		Method:    "group-get",
		Arguments: map[string]any{"group": "throttled"},
	})
	if res.Result != "success" {
		t.Fatalf("group-get failed: %s", res.Result)
	}
	groups := res.Arguments["group"].([]engine.BandwidthGroup)
	if len(groups) != 1 || groups[0].SpeedLimitDown != 500 || groups[0].HonorsSessionLimits {
		t.Fatalf("unexpected group-get result: %+v", groups)
	}

	// 3. Add torrent with labels and group, then update via torrent-set
	torrent, _ := makeTorrent(t, "lbl.bin", 16384, 16384)
	res = s.dispatch(Request{
		Method: "torrent-add",
		Arguments: map[string]any{
			"metainfo": b64(torrent),
			"paused":   true,
			"labels":   []any{"movies"},
			"group":    "throttled",
		},
	})
	if res.Result != "success" {
		t.Fatalf("torrent-add failed: %s", res.Result)
	}

	res = s.dispatch(Request{
		Method: "torrent-set",
		Arguments: map[string]any{
			"ids":    []any{1},
			"labels": []any{"movies", "4k"},
		},
	})
	if res.Result != "success" {
		t.Fatalf("torrent-set labels failed: %s", res.Result)
	}

	res = s.dispatch(Request{
		Method: "torrent-get",
		Arguments: map[string]any{
			"ids":    []any{1},
			"fields": []any{"labels", "group"},
		},
	})
	if res.Result != "success" {
		t.Fatalf("torrent-get failed: %s", res.Result)
	}
	tor := res.Arguments["torrents"].([]map[string]any)[0]
	if tor["group"] != "throttled" {
		t.Errorf("expected group=throttled, got %v", tor["group"])
	}
	lbls := tor["labels"].([]string)
	if len(lbls) != 2 || lbls[0] != "movies" || lbls[1] != "4k" {
		t.Errorf("expected labels [movies 4k], got %v", lbls)
	}
}

func TestRPCAltSpeedTimeSettings(t *testing.T) {
	eng := engine.NewEngine(t.TempDir(), 0)
	eng.ConfigDir = t.TempDir()
	s := NewServer("test-session", eng)

	res := s.dispatch(Request{
		Method: "session-set",
		Arguments: map[string]any{
			"alt-speed-time-enabled": true,
			"alt-speed-time-begin":   float64(480),
			"alt-speed-time-end":     float64(1080),
			"alt-speed-time-day":     float64(62),
		},
	})
	if res.Result != "success" {
		t.Fatalf("session-set alt-speed-time failed: %s", res.Result)
	}

	res = s.dispatch(Request{
		Method: "session-get",
		Arguments: map[string]any{
			"fields": []any{"alt-speed-time-enabled", "alt-speed-time-begin", "alt-speed-time-end", "alt-speed-time-day"},
		},
	})
	if res.Result != "success" {
		t.Fatalf("session-get failed: %s", res.Result)
	}
	if res.Arguments["alt-speed-time-enabled"] != true ||
		res.Arguments["alt-speed-time-begin"] != 480 ||
		res.Arguments["alt-speed-time-end"] != 1080 ||
		res.Arguments["alt-speed-time-day"] != 62 {
		t.Errorf("unexpected alt-speed-time values: %+v", res.Arguments)
	}
}
