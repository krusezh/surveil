package guard

import (
	"context"
	"time"

	"surveil/internal/adapter"
	"surveil/internal/calendar"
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

func Watch(ctx context.Context, sources []adapter.Adapter, resets map[string]chan struct{}, cal *calendar.Calendar, report func(string, string)) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			for _, a := range sources {
				if !cal.Active(a.Market(), now) {
					continue
				}
				h := a.Health()
				if !h.Connected || !h.Passive && now.Sub(h.LastTransportAt) > 90*time.Second {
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
	}
}
