package engine

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"surveil/internal/config"
	"surveil/internal/guard"
	"surveil/internal/model"
)

const bucketWidth = 5 * time.Second
const bucketCount = int(30*time.Minute/bucketWidth) + 2

type bucket struct {
	number                 int64
	first, last            time.Time
	open, high, low, close float64
	volume                 float64
}

type symbolState struct {
	epoch      uint64
	first      time.Time
	last       model.MarketEvent
	buckets    []bucket
	rolling    float64
	cumulative float64
	cumDay     string
	hasCum     bool
	hasDelta   bool
	wallets    map[string]time.Time
}

type Engine struct {
	store   *config.Store
	snap    *config.Snapshot
	epoch   func(string) uint64
	states  map[string]*symbolState
	cold    guard.Cooldown
	report  func(string, string)
	Cooled  atomic.Uint64
	Dropped atomic.Uint64
	Active  atomic.Int64
}

func New(store *config.Store, epoch func(string) uint64, report func(string, string)) *Engine {
	return &Engine{store: store, snap: store.Load(), epoch: epoch, states: make(map[string]*symbolState),
		cold: make(guard.Cooldown), report: report}
}

func (e *Engine) reload() {
	next := e.store.Load()
	if next == e.snap {
		return
	}
	old := e.snap.Config
	for key, s := range e.states {
		changed := old.SubscriptionKey(s.last.SourceID) != next.Config.SubscriptionKey(s.last.SourceID)
		for _, r := range append(append([]config.Rule{}, old.Rules...), next.Config.Rules...) {
			if !r.Matches(s.last) {
				continue
			}
			var before, after config.Rule
			for _, v := range old.Rules {
				if v.ID == r.ID {
					before = v
				}
			}
			for _, v := range next.Config.Rules {
				if v.ID == r.ID {
					after = v
				}
			}
			changed = changed || !reflect.DeepEqual(before, after)
		}
		if changed {
			delete(e.states, key)
			for cooldown := range e.cold {
				if strings.HasPrefix(cooldown, key+"\x00") {
					delete(e.cold, cooldown)
				}
			}
		}
	}
	e.snap = next
}

func (e *Engine) Process(ev model.MarketEvent) []model.RawSignal {
	e.reload()
	if ev.Epoch != e.epoch(ev.SourceID) {
		return nil
	}
	c := e.snap.Config
	switch ev.SourceID {
	case "binance_spot", "binance_futures":
		watched := slices.Contains(c.Markets.Crypto.Symbols, ev.Symbol)
		if !watched && (!c.Markets.Crypto.AllMarket || ev.VolumeKind == model.VolumeDeltaQuote) {
			return nil
		}
	case "finnhub", "alpaca":
		if !slices.Contains(c.Markets.USStock.Symbols, ev.Symbol) {
			return nil
		}
	case "tencent", "eastmoney":
		if !slices.Contains(c.Markets.AShare.Symbols, ev.Symbol) {
			return nil
		}
	}
	key := ev.SourceID + "\x00" + ev.Symbol
	s := e.states[key]
	if s == nil || s.epoch != ev.Epoch || ev.EventTime.Sub(s.last.EventTime) > 30*time.Minute {
		s = &symbolState{epoch: ev.Epoch, first: ev.EventTime, wallets: make(map[string]time.Time)}
		e.states[key] = s
	}
	if ev.Type == model.EventQuote && ev.EventTime.Before(s.last.EventTime) {
		return nil
	}
	horizon := ev.EventTime
	if horizon.Before(s.last.EventTime) {
		horizon = s.last.EventTime
	}
	if ev.Type != model.EventQuote && horizon.Before(ev.RecvTime) {
		horizon = ev.RecvTime
	}
	previous := s.last.Price
	if ev.Type == model.EventQuote {
		if ev.Price <= 0 {
			return nil
		}
		if ev.VolumeKind == model.VolumeRolling24hQuote {
			s.rolling = ev.QuoteVolume
			if s.hasDelta || ev.Market == model.Crypto && slices.Contains(e.snap.Config.Markets.Crypto.Symbols, ev.Symbol) {
				return nil
			}
		}
		if ev.VolumeKind == model.VolumeDeltaQuote {
			if !s.hasDelta {
				s.first = ev.EventTime
				clear(s.buckets)
				previous = 0
			}
			s.hasDelta = true
		}
		if s.buckets == nil {
			s.buckets = make([]bucket, bucketCount)
		}
		s.add(ev)
	} else if ev.Type == model.EventSmartMoneyBuy {
		if ev.EventTime.After(s.wallets[ev.OnChain.Wallet]) {
			s.wallets[ev.OnChain.Wallet] = ev.EventTime
		}
		for wallet, at := range s.wallets {
			if !at.After(horizon.Add(-15 * time.Minute)) {
				delete(s.wallets, wallet)
			}
		}
	}
	if !ev.EventTime.Before(s.last.EventTime) {
		s.last = ev
	}
	var signals []model.RawSignal
	for _, r := range e.snap.Config.Rules {
		if !r.Matches(ev) || s.rolling < r.MinLiquidity24 {
			continue
		}
		signal := model.RawSignal{Event: ev, RuleID: r.ID, Direction: r.Type}
		hit := false
		switch ev.Type {
		case model.EventQuote:
			warm := ev.EventTime.Sub(s.first) >= r.Window
			switch r.Type {
			case "threshold_up":
				hit = previous > 0 && previous <= r.Threshold && ev.Price > r.Threshold
			case "threshold_down":
				hit = previous > 0 && previous >= r.Threshold && ev.Price < r.Threshold
			case "change_up", "change_down":
				if base := s.baseline(ev.EventTime.Add(-r.Window)); warm && base > 0 {
					signal.ChangePercent = (ev.Price/base - 1) * 100
					hit = r.Type == "change_up" && signal.ChangePercent >= r.Threshold ||
						r.Type == "change_down" && signal.ChangePercent <= -r.Threshold
				}
			case "volume":
				history := r.Window
				if r.VolumeRatio > 0 {
					history *= 2
				}
				if ev.VolumeKind != model.VolumeRolling24hQuote && ev.EventTime.Sub(s.first) >= history {
					end := ev.EventTime.Truncate(bucketWidth)
					signal.WindowVolume = s.volume(end.Add(-r.Window), end)
					base := s.volume(end.Add(-2*r.Window), end.Add(-r.Window))
					if base > 0 {
						signal.VolumeRatio = signal.WindowVolume / base
					}
					hit = signal.WindowVolume > 0 && signal.WindowVolume >= r.MinVolume &&
						(r.VolumeRatio == 0 || base > 0 && signal.VolumeRatio >= r.VolumeRatio)
					if r.Threshold != 0 {
						price := s.baseline(ev.EventTime.Add(-r.Window))
						if price <= 0 {
							hit = false
						} else {
							signal.ChangePercent = (ev.Price/price - 1) * 100
							hit = hit && (r.Threshold > 0 && signal.ChangePercent >= r.Threshold ||
								r.Threshold < 0 && signal.ChangePercent <= r.Threshold)
						}
					}
				}
			}
		case model.EventSmartMoneyBuy:
			if r.Type == "smart_money" {
				for _, at := range s.wallets {
					if at.After(horizon.Add(-r.Window)) {
						signal.WalletCount++
					}
				}
				hit = signal.WalletCount >= r.MinWallets
			}
		case model.EventLaunchpadMigration:
			hit = r.Type == "migration"
		}
		if !hit {
			continue
		}
		coolKey := key + "\x00" + r.ID
		if !e.cold.Take(coolKey, ev.RecvTime, r.Cooldown) {
			e.Cooled.Add(1)
			continue
		}
		signals = append(signals, signal)
	}
	e.Active.Store(int64(len(e.cold)))
	return signals
}

func (s *symbolState) add(ev model.MarketEvent) {
	delta := 0.0
	switch ev.VolumeKind {
	case model.VolumeDeltaQuote:
		delta = ev.QuoteVolume
	case model.VolumeCumDayQuote:
		day := ev.EventTime.In(time.FixedZone("CST", 8*3600)).Format(time.DateOnly)
		if s.hasCum && day == s.cumDay && ev.QuoteVolume >= s.cumulative {
			delta = ev.QuoteVolume - s.cumulative
		} else {
			clear(s.buckets)
			s.first = ev.EventTime
		}
		s.hasCum, s.cumulative, s.cumDay = true, ev.QuoteVolume, day
	}
	n := ev.EventTime.UnixNano() / int64(bucketWidth)
	b := &s.buckets[n%int64(bucketCount)]
	if b.number != n {
		*b = bucket{number: n, first: ev.EventTime, open: ev.Price, high: ev.Price, low: ev.Price}
	}
	b.last, b.close = ev.EventTime, ev.Price
	b.high, b.low = max(b.high, ev.Price), min(b.low, ev.Price)
	b.volume += delta
}

func (s *symbolState) baseline(at time.Time) float64 {
	var latest time.Time
	var price float64
	for i := range s.buckets {
		b := &s.buckets[i]
		if !b.last.After(at) && b.last.After(latest) {
			latest, price = b.last, b.close
		}
	}
	return price
}

func (s *symbolState) volume(start, end time.Time) float64 {
	sum := 0.0
	for i := range s.buckets {
		b := &s.buckets[i]
		at := time.Unix(0, b.number*int64(bucketWidth))
		if !at.Before(start) && at.Before(end) {
			sum += b.volume
		}
	}
	return sum
}

func (e *Engine) Run(ctx context.Context, quotes, critical <-chan model.MarketEvent, out chan<- model.RawSignal) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for quotes != nil || critical != nil {
		var ev model.MarketEvent
		var ok bool
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			e.cold.Clean(now)
			e.Active.Store(int64(len(e.cold)))
			for key, state := range e.states {
				if now.Sub(state.last.RecvTime) > 30*time.Minute {
					delete(e.states, key)
				}
			}
			continue
		case ev, ok = <-critical:
			if !ok {
				critical = nil
				continue
			}
		case ev, ok = <-quotes:
			if !ok {
				quotes = nil
				continue
			}
		}
		for _, signal := range e.Process(ev) {
			select {
			case out <- signal:
			default:
				delete(e.cold, signal.Event.SourceID+"\x00"+signal.Event.Symbol+"\x00"+signal.RuleID)
				e.Active.Store(int64(len(e.cold)))
				e.Dropped.Add(1)
				e.report("engine", "signal queue overflow; signal lost")
			}
		}
	}
}
