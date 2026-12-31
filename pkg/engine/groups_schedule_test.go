package engine

import (
	"testing"
	"time"

	"github.com/hernanihf/get-torrent-client/pkg/metainfo"
)

func TestBandwidthGroupsAndLabelsPersist(t *testing.T) {
	configDir, downloadDir := t.TempDir(), t.TempDir()
	eng := NewEngine(downloadDir, 0)
	eng.ConfigDir = configDir
	defer eng.Close()

	meta, _ := metainfo.FromInfoBytes(buildTorrent(t, "grp.bin", make([]byte, 16384), 16384), nil)
	raw, _ := meta.Marshal()
	mt, err := eng.AddTorrentBytes(raw)
	if err != nil {
		t.Fatal(err)
	}

	eng.SetGroup("media", func(g *BandwidthGroup) {
		g.SpeedLimitDownEnabled = true
		g.SpeedLimitDown = 250
		g.HonorsSessionLimits = false
	})
	if err := eng.SetTorrentGroup(mt.ID, "media"); err != nil {
		t.Fatal(err)
	}
	if err := eng.SetTorrentLabels(mt.ID, []string{"linux", "iso", "linux"}); err != nil {
		t.Fatal(err)
	}

	// HonorsSessionLimits=false on group -> limitersFor should have torrent + group (2), not session (3)
	if lims := eng.limitersFor(mt, false); len(lims) != 2 {
		t.Errorf("expected 2 limiters (torrent + group), got %d", len(lims))
	}

	if err := eng.SaveState(); err != nil {
		t.Fatal(err)
	}

	restored := NewEngine(downloadDir, 0)
	restored.ConfigDir = configDir
	defer restored.Close()
	if err := restored.LoadState(); err != nil {
		t.Fatal(err)
	}

	groups := restored.GetGroups(nil)
	if len(groups) != 1 || groups[0].Name != "media" || groups[0].SpeedLimitDown != 250 || groups[0].HonorsSessionLimits {
		t.Errorf("unexpected restored groups: %+v", groups)
	}

	ts := restored.ListTorrents()
	if len(ts) != 1 {
		t.Fatalf("expected 1 torrent, got %d", len(ts))
	}
	st := ts[0].Status()
	if st.Group != "media" || len(st.Labels) != 2 || st.Labels[0] != "linux" || st.Labels[1] != "iso" {
		t.Errorf("unexpected restored group/labels: group=%q labels=%v", st.Group, st.Labels)
	}
}

func TestAltSpeedSchedule(t *testing.T) {
	// Monday 2026-01-05
	monMorning := time.Date(2026, 1, 5, 10, 0, 0, 0, time.UTC) // Mon = bit 2
	monNight := time.Date(2026, 1, 5, 23, 0, 0, 0, time.UTC)
	tueEarly := time.Date(2026, 1, 6, 4, 0, 0, 0, time.UTC) // Tue = bit 4
	sunMorning := time.Date(2026, 1, 4, 10, 0, 0, 0, time.UTC)

	// Same-day window: 09:00 (540) to 17:00 (1020), Mon-Fri (2+4+8+16+32 = 62)
	if !isAltSpeedWindowActive(monMorning, 540, 1020, 62) {
		t.Errorf("expected Mon 10:00 to be inside 09:00-17:00 weekdays")
	}
	if isAltSpeedWindowActive(monNight, 540, 1020, 62) {
		t.Errorf("expected Mon 23:00 to be outside 09:00-17:00")
	}
	if isAltSpeedWindowActive(sunMorning, 540, 1020, 62) {
		t.Errorf("expected Sun 10:00 to be outside Mon-Fri mask")
	}

	// Overnight window: 22:00 (1320) to 06:00 (360) on Monday only (bit 2)
	if !isAltSpeedWindowActive(monNight, 1320, 360, 2) {
		t.Errorf("expected Mon 23:00 to be inside Mon 22:00-06:00")
	}
	if !isAltSpeedWindowActive(tueEarly, 1320, 360, 2) {
		t.Errorf("expected Tue 04:00 to be inside Mon 22:00-06:00 overnight window")
	}

	eng := NewEngine(t.TempDir(), 0)
	defer eng.Close()
	eng.UpdateSettings(func(st *Settings) {
		st.AltSpeedTimeEnabled = true
		st.AltSpeedTimeBegin = 540
		st.AltSpeedTimeEnd = 1020
		st.AltSpeedTimeDay = 127
	})
	eng.ApplyAltSpeedSchedule(monMorning)
	if !eng.Settings().AltSpeedEnabled {
		t.Errorf("expected AltSpeedEnabled=true during scheduled window")
	}
	eng.ApplyAltSpeedSchedule(monNight)
	if eng.Settings().AltSpeedEnabled {
		t.Errorf("expected AltSpeedEnabled=false outside scheduled window")
	}
}
