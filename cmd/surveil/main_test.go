package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

type replaySource struct {
	*adapter.State
	events []model.MarketEvent
}

type healthSource struct {
	*adapter.State
	snapshot adapter.Health
}

func (s *healthSource) Health() adapter.Health { return s.snapshot }
func (s *healthSource) Run(ctx context.Context, _ *adapter.EventSink, _ <-chan struct{}) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestHealthRequiresActiveTransportsButNotWebhookTraffic(t *testing.T) {
	c := config.Defaults()
	c.Notify.Telegram.Enabled = false
	a, err := newApplication("", c)
	if err != nil {
		t.Fatal(err)
	}
	a.up.Store(true)
	for _, tc := range []struct {
		name   string
		health adapter.Health
		status int
	}{
		{"disconnected", adapter.Health{}, 503},
		{"fresh", adapter.Health{Connected: true, LastTransportAt: time.Now()}, 200},
		{"stale", adapter.Health{Connected: true, LastTransportAt: time.Now().Add(-91 * time.Second)}, 503},
		{"passive", adapter.Health{Connected: true, Passive: true}, 200},
		{"parser paused", adapter.Health{Connected: true, Passive: true, PausedUntil: time.Now().Add(time.Hour).Unix()}, 503},
		{"parser pause brief", adapter.Health{Connected: true, Passive: true, PausedUntil: time.Now().Add(30 * time.Second).Unix()}, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a.sources = []adapter.Adapter{&healthSource{State: &adapter.State{ID: "test", MarketKind: model.Solana}, snapshot: tc.health}}
			w := httptest.NewRecorder()
			a.health(w, httptest.NewRequest("GET", "/healthz", nil))
			var body struct{ OK bool }
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || body.OK != (tc.status == 200) {
				t.Fatalf("status=%d body=%s", w.Code, w.Body)
			}
		})
	}
}

func TestMigrationOnlyDoesNotStartAnIdleHeliusConnection(t *testing.T) {
	c := config.Defaults()
	c.Notify.Telegram.Enabled = false
	c.Markets.Solana.Enabled = true
	c.Markets.Solana.PumpPortal = true
	a, err := newApplication("", c)
	if err != nil {
		t.Fatal(err)
	}
	if a.helius != nil || len(a.sources) != 1 || a.sources[0].Name() != "pumpportal" {
		t.Fatal("migration-only mode started unused wallet ingestion")
	}
}

func (r *replaySource) Run(ctx context.Context, sink *adapter.EventSink, _ <-chan struct{}) error {
	r.Begin()
	defer r.End()
	for _, ev := range r.events {
		sink.Emit(ctx, r.State, ev)
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestReplayPartialEnrichmentCooldownAndShutdown(t *testing.T) {
	var oi, sent atomic.Int64
	messages := make(chan string, 4)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/openInterest":
			oi.Add(1)
			w.WriteHeader(503)
			fmt.Fprint(w, `{}`)
		case "/fapi/v1/premiumIndex":
			fmt.Fprint(w, `{"lastFundingRate":"0.001"}`)
		case "/telegram":
			var body struct{ Text string }
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			sent.Add(1)
			messages <- body.Text
			fmt.Fprint(w, `{"ok":true}`)
		}
	}))
	defer upstream.Close()
	c := config.Defaults()
	c.Server.ListenAddr = "127.0.0.1:0"
	c.Markets.Crypto.Symbols = []string{"TEST"}
	c.Rules = []config.Rule{{ID: "cross", Market: model.Crypto, Type: "threshold_up", Threshold: 100, Cooldown: time.Minute}}
	a, err := newApplication("", c)
	if err != nil {
		t.Fatal(err)
	}
	a.pool.BinanceURL, a.notifier.URL = upstream.URL, upstream.URL+"/telegram"
	replay := &replaySource{State: &adapter.State{ID: "binance_futures", MarketKind: model.Crypto}}
	f, err := os.Open("../../testdata/replay/binance.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	now := time.Now()
	for scanner.Scan() {
		var line struct {
			Offset int64   `json:"offset_ms"`
			Price  float64 `json:"price"`
			Volume float64 `json:"quote_volume"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			t.Fatal(err)
		}
		replay.events = append(replay.events, model.MarketEvent{Symbol: "TEST", Price: line.Price,
			QuoteVolume: line.Volume, EventTime: now.Add(time.Duration(line.Offset) * time.Millisecond),
			RecvTime: now.Add(time.Duration(line.Offset) * time.Millisecond)})
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	a.add(replay)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.run(ctx) }()
	select {
	case text := <-messages:
		if !strings.Contains(text, "Funding: 0.001") || strings.Contains(text, "OI:") {
			t.Fatalf("partial alert: %s", text)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no replay alert")
	}
	record := httptest.NewRecorder()
	a.health(record, httptest.NewRequest("GET", "/healthz", nil))
	if record.Code != 200 || a.engine.Cooled.Load() != 1 {
		t.Fatalf("health/cooldown: %s", record.Body.String())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("shutdown did not converge")
	}
	if oi.Load() != 1 || sent.Load() != 1 {
		t.Fatalf("dedup failed: OI=%d sent=%d", oi.Load(), sent.Load())
	}
}
