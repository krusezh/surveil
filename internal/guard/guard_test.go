package guard

import (
	"context"
	"testing"
	"time"

	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/calendar"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

type testSource struct {
	market model.Market
	health adapter.Health
}

func (s testSource) Name() string           { return "test" }
func (s testSource) Market() model.Market   { return s.market }
func (s testSource) Health() adapter.Health { return s.health }
func (s testSource) Run(ctx context.Context, _ *adapter.EventSink, _ <-chan struct{}) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestWatchChecksHeartbeatWithoutTreatingQuietMarketsAsOutages(t *testing.T) {
	now := time.Date(2026, 11, 30, 15, 0, 0, 0, time.UTC)
	cal, err := calendar.New(config.Defaults())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name          string
		market        model.Market
		health        adapter.Health
		at            time.Time
		report, reset bool
	}{
		{"fresh", model.Crypto, adapter.Health{Connected: true, LastTransportAt: now}, now, false, false},
		{"stale", model.Crypto, adapter.Health{Connected: true, LastTransportAt: now.Add(-91 * time.Second)}, now, true, true},
		{"disconnected", model.Solana, adapter.Health{}, now, true, false},
		{"quiet webhook", model.Solana, adapter.Health{Connected: true, Passive: true}, now, false, false},
		{"parser paused", model.Solana, adapter.Health{Connected: true, Passive: true, PausedUntil: now.Add(time.Hour).Unix()}, now, false, false},
		{"closed stocks", model.USStock, adapter.Health{}, now.AddDate(0, 0, -2), false, false},
		{"open stocks", model.USStock, adapter.Health{}, now, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := testSource{tc.market, tc.health}
			reset := make(chan struct{}, 1)
			reports := 0
			check(tc.at, []adapter.Adapter{source}, map[string]chan struct{}{"test": reset}, cal,
				func(string, string) { reports++ })
			if (reports == 1) != tc.report || (len(reset) == 1) != tc.reset {
				t.Fatalf("reports=%d resets=%d", reports, len(reset))
			}
		})
	}
}
