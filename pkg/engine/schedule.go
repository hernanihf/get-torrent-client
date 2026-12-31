package engine

import "time"

// isAltSpeedWindowActive reports whether now falls inside the scheduled turtle-mode window.
// beginMin and endMin are minutes from midnight [0..1439]; dayMask is Transmission's weekday
// bitmask (Sun=1, Mon=2, Tue=4, Wed=8, Thu=16, Fri=32, Sat=64, All=127).
func isAltSpeedWindowActive(now time.Time, beginMin, endMin, dayMask int) bool {
	if dayMask == 0 {
		return false
	}
	todayBit := 1 << uint(now.Weekday())
	curMin := now.Hour()*60 + now.Minute()

	if beginMin == endMin {
		return (dayMask & todayBit) != 0
	}
	if beginMin < endMin {
		return (dayMask&todayBit) != 0 && curMin >= beginMin && curMin < endMin
	}
	// Window crosses midnight (e.g. 22:00 to 06:00).
	yesterday := now.AddDate(0, 0, -1)
	yesterdayBit := 1 << uint(yesterday.Weekday())
	return ((dayMask&todayBit) != 0 && curMin >= beginMin) ||
		((dayMask&yesterdayBit) != 0 && curMin < endMin)
}

// ApplyAltSpeedSchedule evaluates the turtle-mode schedule at now and updates AltSpeedEnabled if enabled.
func (e *Engine) ApplyAltSpeedSchedule(now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.applyAltSpeedScheduleLocked(now)
}

func (e *Engine) applyAltSpeedScheduleLocked(now time.Time) {
	if !e.AltSpeedTimeEnabled {
		return
	}
	want := isAltSpeedWindowActive(now, e.AltSpeedTimeBegin, e.AltSpeedTimeEnd, e.AltSpeedTimeDay)
	if e.AltSpeedEnabled != want {
		e.AltSpeedEnabled = want
		e.applyLimitsLocked()
	}
}

// StartAltSpeedScheduler starts a background loop that checks the turtle-mode schedule at interval
// until Close.
func (e *Engine) StartAltSpeedScheduler(interval time.Duration) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	e.ApplyAltSpeedSchedule(time.Now())
	e.bg.Add(1)
	go func() {
		defer e.bg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-e.ctx.Done():
				return
			case now := <-ticker.C:
				e.ApplyAltSpeedSchedule(now)
			}
		}
	}()
}
