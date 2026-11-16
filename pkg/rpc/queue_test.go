package rpc

import (
	"fmt"
	"testing"
)

func TestRPCQueueMovesAndPosition(t *testing.T) {
	env := newEnv(t, Options{})

	// Add 3 magnets
	for i := 1; i <= 3; i++ {
		uri := fmt.Sprintf("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef0123456%d&dn=t%d", i, i)
		resp := env.call(t, "torrent-add", map[string]any{"filename": uri, "paused": true})
		if resp.Result != "success" {
			t.Fatalf("torrent-add %d failed: %s", i, resp.Result)
		}
	}

	getQueue := func() []int {
		resp := env.call(t, "torrent-get", map[string]any{"fields": []any{"id", "queuePosition"}})
		if resp.Result != "success" {
			t.Fatalf("torrent-get failed: %s", resp.Result)
		}
		raw := resp.Arguments["torrents"].([]any)
		res := make([]int, len(raw))
		for _, item := range raw {
			m := item.(map[string]any)
			id := int(m["id"].(float64))
			pos := int(m["queuePosition"].(float64))
			res[pos] = id
		}
		return res
	}

	// Initial queue order: [1, 2, 3]
	initial := getQueue()
	if initial[0] != 1 || initial[1] != 2 || initial[2] != 3 {
		t.Fatalf("initial queue expected [1, 2, 3], got %v", initial)
	}

	// Move ID 3 to top -> [3, 1, 2]
	resp := env.call(t, "queue-move-top", map[string]any{"ids": []any{3}})
	if resp.Result != "success" {
		t.Fatalf("queue-move-top failed: %s", resp.Result)
	}
	afterTop := getQueue()
	if afterTop[0] != 3 || afterTop[1] != 1 || afterTop[2] != 2 {
		t.Fatalf("after queue-move-top expected [3, 1, 2], got %v", afterTop)
	}

	// Move ID 3 down -> [1, 3, 2]
	resp = env.call(t, "queue-move-down", map[string]any{"ids": []any{3}})
	if resp.Result != "success" {
		t.Fatalf("queue-move-down failed: %s", resp.Result)
	}
	afterDown := getQueue()
	if afterDown[0] != 1 || afterDown[1] != 3 || afterDown[2] != 2 {
		t.Fatalf("after queue-move-down expected [1, 3, 2], got %v", afterDown)
	}

	// Move ID 3 up -> [3, 1, 2]
	resp = env.call(t, "queue-move-up", map[string]any{"ids": []any{3}})
	if resp.Result != "success" {
		t.Fatalf("queue-move-up failed: %s", resp.Result)
	}
	afterUp := getQueue()
	if afterUp[0] != 3 || afterUp[1] != 1 || afterUp[2] != 2 {
		t.Fatalf("after queue-move-up expected [3, 1, 2], got %v", afterUp)
	}

	// Move ID 3 to bottom -> [1, 2, 3]
	resp = env.call(t, "queue-move-bottom", map[string]any{"ids": []any{3}})
	if resp.Result != "success" {
		t.Fatalf("queue-move-bottom failed: %s", resp.Result)
	}
	afterBottom := getQueue()
	if afterBottom[0] != 1 || afterBottom[1] != 2 || afterBottom[2] != 3 {
		t.Fatalf("after queue-move-bottom expected [1, 2, 3], got %v", afterBottom)
	}

	// Set queuePosition explicitly on ID 1 to 2 -> [2, 3, 1]
	resp = env.call(t, "torrent-set", map[string]any{"ids": []any{1}, "queuePosition": 2})
	if resp.Result != "success" {
		t.Fatalf("torrent-set queuePosition failed: %s", resp.Result)
	}
	afterSet := getQueue()
	if afterSet[0] != 2 || afterSet[1] != 3 || afterSet[2] != 1 {
		t.Fatalf("after torrent-set queuePosition expected [2, 3, 1], got %v", afterSet)
	}
}

func TestRPCQueueSessionSettings(t *testing.T) {
	env := newEnv(t, Options{})

	// Check default session settings
	resp := env.call(t, "session-get", map[string]any{
		"fields": []any{
			"download-queue-enabled", "download-queue-size",
			"seed-queue-enabled", "seed-queue-size",
			"queue-stalled-enabled", "queue-stalled-minutes",
		},
	})
	if resp.Result != "success" {
		t.Fatalf("session-get failed: %s", resp.Result)
	}
	args := resp.Arguments
	if args["download-queue-enabled"] != true {
		t.Errorf("expected download-queue-enabled=true, got %v", args["download-queue-enabled"])
	}
	if int(args["download-queue-size"].(float64)) != 5 {
		t.Errorf("expected download-queue-size=5, got %v", args["download-queue-size"])
	}

	// Update session settings
	resp = env.call(t, "session-set", map[string]any{
		"download-queue-enabled": false,
		"download-queue-size":    8,
		"seed-queue-enabled":     true,
		"seed-queue-size":        12,
		"queue-stalled-enabled":  false,
		"queue-stalled-minutes":  45,
	})
	if resp.Result != "success" {
		t.Fatalf("session-set failed: %s", resp.Result)
	}

	// Verify updated
	resp = env.call(t, "session-get", map[string]any{
		"fields": []any{
			"download-queue-enabled", "download-queue-size",
			"seed-queue-enabled", "seed-queue-size",
			"queue-stalled-enabled", "queue-stalled-minutes",
		},
	})
	args = resp.Arguments
	if args["download-queue-enabled"] != false {
		t.Errorf("expected download-queue-enabled=false, got %v", args["download-queue-enabled"])
	}
	if int(args["download-queue-size"].(float64)) != 8 {
		t.Errorf("expected download-queue-size=8, got %v", args["download-queue-size"])
	}
	if args["seed-queue-enabled"] != true {
		t.Errorf("expected seed-queue-enabled=true, got %v", args["seed-queue-enabled"])
	}
	if int(args["seed-queue-size"].(float64)) != 12 {
		t.Errorf("expected seed-queue-size=12, got %v", args["seed-queue-size"])
	}
	if args["queue-stalled-enabled"] != false {
		t.Errorf("expected queue-stalled-enabled=false, got %v", args["queue-stalled-enabled"])
	}
	if int(args["queue-stalled-minutes"].(float64)) != 45 {
		t.Errorf("expected queue-stalled-minutes=45, got %v", args["queue-stalled-minutes"])
	}
}
