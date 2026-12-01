package engine

import (
	"math"
	"testing"
	"time"

	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

func testEngine(rules ...config.Rule) (*Engine, *uint64) {
	c := config.Defaults()
	c.Rules = rules
	epoch := uint64(1)
	return New(config.NewStore(c), func(string) uint64 { return epoch }, func(string, string) {}), &epoch
}

var baseTime = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

func quote(at time.Duration, price, volume float64, kind model.VolumeKind) model.MarketEvent {
	atTime := baseTime.Add(at)
	return model.MarketEvent{Market: model.Crypto, SourceID: "test", Epoch: 1, Symbol: "TEST",
		Price: price, QuoteVolume: volume, VolumeKind: kind, EventTime: atTime, RecvTime: atTime}
}

func TestVolumeRequiresTwoWindowsAndIgnoresRollingStatistics(t *testing.T) {
	for _, kind := range []model.VolumeKind{model.VolumeDeltaQuote, model.VolumeRolling24hQuote} {
		t.Run(string(rune('0'+kind)), func(t *testing.T) {
			e, _ := testEngine(config.Rule{ID: "volume", Market: model.Crypto, Type: "volume",
				Window: 10 * time.Second, MinVolume: 50, VolumeRatio: 2, Cooldown: time.Minute})
			for i, volume := range []float64{10, 10, 30, 30, 30} {
				got := e.Process(quote(time.Duration(i)*5*time.Second, 100, volume, kind))
				want := i == 4 && kind == model.VolumeDeltaQuote
				if (len(got) > 0) != want {
					t.Fatalf("tick %d, kind %d: %+v", i, kind, got)
				}
			}
		})
	}
}

func TestThresholdEpochAndCooldown(t *testing.T) {
	e, epoch := testEngine(config.Rule{ID: "break", Market: model.Crypto, Type: "threshold_up",
		Threshold: 100, Cooldown: time.Minute})
	if got := e.Process(quote(0, 101, 1, model.VolumeDeltaQuote)); len(got) != 0 {
		t.Fatal("startup manufactured a crossing")
	}
	e.Process(quote(time.Second, 99, 1, model.VolumeDeltaQuote))
	if got := e.Process(quote(2*time.Second, 101, 1, model.VolumeDeltaQuote)); len(got) != 1 {
		t.Fatal("crossing not detected")
	}
	e.Process(quote(3*time.Second, 99, 1, model.VolumeDeltaQuote))
	if got := e.Process(quote(4*time.Second, 101, 1, model.VolumeDeltaQuote)); len(got) != 0 {
		t.Fatal("cooldown did not suppress crossing")
	}
	*epoch = 2
	if got := e.Process(quote(2*time.Minute, 200, 1, model.VolumeDeltaQuote)); len(got) != 0 {
		t.Fatal("stale epoch accepted")
	}
	ev := quote(2*time.Minute, 200, 1, model.VolumeDeltaQuote)
	ev.Epoch = 2
	if got := e.Process(ev); len(got) != 0 {
		t.Fatal("reconnect reused old baseline")
	}
}

func TestRingExpiry(t *testing.T) {
	e, _ := testEngine()
	for i := range bucketCount + 2 {
		e.Process(quote(time.Duration(i)*bucketWidth, 100, 1, model.VolumeDeltaQuote))
	}
	s := e.states["test\x00TEST"]
	if old, recent := s.volume(baseTime, baseTime.Add(bucketWidth)), s.volume(baseTime.Add(30*time.Minute), baseTime.Add(31*time.Minute)); old != 0 || recent == 0 {
		t.Fatalf("ring retained old=%v recent=%v", old, recent)
	}
}

func TestChangeRulesWarmUpAndUseBaselineBeforeCutoff(t *testing.T) {
	for _, direction := range []struct {
		rule          string
		price, change float64
	}{{"change_up", 110, 10}, {"change_down", 90, -10}} {
		t.Run(direction.rule, func(t *testing.T) {
			e, _ := testEngine(config.Rule{ID: "change", Market: model.Crypto, Type: direction.rule,
				Window: time.Minute, Threshold: 5})
			e.Process(quote(0, 100, 1, model.VolumeDeltaQuote))
			e.Process(quote(4*time.Second, 200, 1, model.VolumeDeltaQuote))
			if got := e.Process(quote(59*time.Second, direction.price, 1, model.VolumeDeltaQuote)); len(got) != 0 {
				t.Fatal("change rule fired before warmup")
			}
			got := e.Process(quote(time.Minute, direction.price, 1, model.VolumeDeltaQuote))
			if len(got) != 1 || math.Abs(got[0].ChangePercent-direction.change) > 1e-9 {
				t.Fatalf("bucket close after cutoff replaced the valid open: %+v", got)
			}
		})
	}
}

func TestChangeRulesRejectGapsAndRewarmAfterReconnect(t *testing.T) {
	e, epoch := testEngine(config.Rule{ID: "change", Market: model.Crypto, Type: "change_up",
		Window: time.Minute, Threshold: 5})
	e.Process(quote(0, 100, 1, model.VolumeDeltaQuote))
	if got := e.Process(quote(90*time.Second, 120, 1, model.VolumeDeltaQuote)); len(got) != 0 {
		t.Fatal("old quote bridged an empty baseline window")
	}
	*epoch = 2
	for _, at := range []time.Duration{91 * time.Second, 150 * time.Second, 151 * time.Second} {
		ev := quote(at, 150, 1, model.VolumeDeltaQuote)
		ev.Epoch = 2
		if at == 91*time.Second {
			ev.Price = 120
		}
		got := e.Process(ev)
		if (len(got) == 1) != (at == 151*time.Second) {
			t.Fatalf("reconnect warmup at %s: %+v", at, got)
		}
	}
}

func TestSmartMoneyCountsIndependentWalletsPerRuleWindow(t *testing.T) {
	e, _ := testEngine(
		config.Rule{ID: "short", Market: model.Solana, Type: "smart_money", Window: time.Minute, MinWallets: 2},
		config.Rule{ID: "long", Market: model.Solana, Type: "smart_money", Window: 5 * time.Minute, MinWallets: 2},
	)
	received := baseTime
	buy := func(at time.Duration, wallet string) []model.RawSignal {
		ev := quote(at, 0, 0, model.VolumeDeltaQuote)
		if ev.EventTime.After(received) {
			received = ev.EventTime
		}
		received = received.Add(time.Millisecond)
		ev.RecvTime = received
		ev.Market, ev.Type, ev.OnChain = model.Solana, model.EventSmartMoneyBuy, &model.OnChainMeta{Wallet: wallet}
		return e.Process(ev)
	}
	buy(0, "A")
	if got := buy(time.Second, "A"); len(got) != 0 {
		t.Fatal("one wallet counted twice")
	}
	if got := buy(2*time.Minute, "B"); len(got) != 1 || got[0].RuleID != "long" {
		t.Fatalf("window counts = %+v", got)
	}
	if got := buy(90*time.Second, "C"); len(got) != 2 {
		t.Fatalf("out-of-order confirmed buyer lost: %+v", got)
	}
	received = baseTime.Add(7 * time.Minute)
	if got := buy(90*time.Second, "D"); len(got) != 0 {
		t.Fatalf("late delivery revived expired quorum: %+v", got)
	}
	if got := buy(8*time.Minute, "C"); len(got) != 0 {
		t.Fatalf("expired wallets counted: %+v", got)
	}
}

func TestPreEpochQuoteIsIgnored(t *testing.T) {
	e, _ := testEngine(config.Rule{ID: "break", Market: model.Crypto, Type: "threshold_up", Threshold: 1})
	ev := quote(0, 100, 1, model.VolumeDeltaQuote)
	ev.EventTime = time.UnixMilli(-10000)
	defer func() {
		if recover() != nil {
			t.Fatal("pre-epoch quote panicked")
		}
	}()
	if got := e.Process(ev); len(got) != 0 {
		t.Fatalf("pre-epoch quote produced %+v", got)
	}
}

func TestAbsoluteVolumeDoesNotRequireRelativeBaseline(t *testing.T) {
	e, _ := testEngine(config.Rule{ID: "absolute", Market: model.Crypto, Type: "volume",
		Window: 10 * time.Second, MinVolume: 20})
	e.Process(quote(0, 100, 10, model.VolumeDeltaQuote))
	e.Process(quote(5*time.Second, 100, 10, model.VolumeDeltaQuote))
	signals := e.Process(quote(10*time.Second, 100, 1, model.VolumeDeltaQuote))
	if len(signals) != 1 || signals[0].WindowVolume != 20 {
		t.Fatalf("absolute volume = %+v", signals)
	}
}
