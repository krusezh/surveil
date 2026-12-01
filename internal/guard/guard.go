package guard

import (
	"context"
	"time"

	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/calendar"
)

type Cooldown map[string]time.Time

func (c Cooldown) Take(key string, now time.Time, duration time.Duration) bool {
	if now.Before(c[key]) {
		return false
	}
	c[key] = now.Add(duration)
	return true
}

func (c Cooldown) Clean(now time.Time) {
	for key, until := range c {
		if !now.Before(until) {
			delete(c, key)
		}
	}
}

func Healthy(h adapter.Health, active bool, now time.Time) bool {
	return !active || h.Connected && (h.Passive || now.Sub(h.LastTransportAt) <= 90*time.Second)
}

func Ready(h adapter.Health, active bool, now time.Time) bool {
	stalled := h.PausedUntil != 0 && time.Unix(h.PausedUntil, 0).Sub(now) > time.Minute
	return Healthy(h, active, now) && !stalled
}

func Watch(ctx context.Context, sources []adapter.Adapter, resets map[string]chan struct{}, cal *calendar.Calendar, report func(string, string)) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			check(now, sources, resets, cal, report)
		}
	}
}

func check(now time.Time, sources []adapter.Adapter, resets map[string]chan struct{}, cal *calendar.Calendar, report func(string, string)) {
	for _, a := range sources {
		h := a.Health()
		if !Healthy(h, cal.Active(a.Market(), now), now) {
			if h.Connected {
				select {
				case resets[a.Name()] <- struct{}{}:
				default:
				}
			}
			report(a.Name(), "source disconnected or transport heartbeat stale")
		}
	}
}
