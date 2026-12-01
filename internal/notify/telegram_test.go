package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

func TestGroupBucketPacesWithoutBurst(t *testing.T) {
	at := time.Unix(100, 0)
	b := bucket{tokens: 0, rate: 1.0 / 3, last: at}
	if got := b.delay(at.Add(time.Second)); got != 2*time.Second {
		t.Fatalf("delay = %s", got)
	}
	if got := b.delay(at.Add(3 * time.Second)); got != 0 {
		t.Fatalf("ready delay = %s", got)
	}
}

func TestStormCombinesPendingAlerts(t *testing.T) {
	texts := make(chan string, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Text string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		texts <- body.Text
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer server.Close()
	c := config.Defaults()
	c.Notify.Telegram.StormThreshold = 3
	c.Notify.Telegram.StormWindow = time.Millisecond
	n, _ := New(c)
	n.URL = server.URL
	in := make(chan model.Alert, 3)
	for range 3 {
		in <- model.Alert{Signal: model.RawSignal{RuleID: "test"}}
	}
	close(in)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	n.Run(ctx, in)
	if len(texts) != 1 {
		t.Fatalf("storm messages = %d", len(texts))
	}
	if text := <-texts; !strings.Contains(text, "3 alerts") {
		t.Fatalf("storm text = %s", text)
	}
}

func TestTelegramRetries429AndStopsOnPermanentError(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(429)
			fmt.Fprint(w, `{"ok":false,"error_code":429,"parameters":{"retry_after":1}}`)
			return
		}
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer server.Close()
	c := config.Defaults()
	n, _ := New(c)
	n.URL = server.URL
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := n.send(ctx, "test"); err != nil || calls.Load() != 2 {
		t.Fatalf("send: %v, calls=%d", err, calls.Load())
	}
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(400)
		fmt.Fprint(w, `{"ok":false,"error_code":400,"description":"chat not found"}`)
	}))
	defer bad.Close()
	n.URL = bad.URL
	n.chat.tokens = 1
	if err := n.send(ctx, "test"); err == nil || !strings.Contains(err.Error(), "chat not found") || calls.Load() != 3 {
		t.Fatalf("permanent error: %v, calls=%d", err, calls.Load())
	}
}

func TestThresholdAlertOmitsFlatChange(t *testing.T) {
	price := model.MarketEvent{Symbol: "BTCUSDT", Price: 100, Currency: "USDT"}
	threshold := Format(model.Alert{Signal: model.RawSignal{RuleID: "break", Direction: "threshold_up", Event: price}})
	if strings.Contains(threshold, "Change:") || !strings.Contains(threshold, "Price:") {
		t.Fatalf("threshold text = %s", threshold)
	}
	change := Format(model.Alert{Signal: model.RawSignal{RuleID: "move", Direction: "change_up", ChangePercent: 3, Event: price}})
	if !strings.Contains(change, "Change: +3.00%") {
		t.Fatalf("change text = %s", change)
	}
	volume := Format(model.Alert{Signal: model.RawSignal{RuleID: "vol", Direction: "volume", ChangePercent: -1.5, WindowVolume: 10, Event: price}})
	if !strings.Contains(volume, "Change: -1.50%") {
		t.Fatalf("priced volume text = %s", volume)
	}
	plain := Format(model.Alert{Signal: model.RawSignal{RuleID: "vol", Direction: "volume", WindowVolume: 10, Event: price}})
	if strings.Contains(plain, "Change:") {
		t.Fatalf("volume without a price condition printed a change: %s", plain)
	}
}

func TestStormSendsSystemAlertsSeparately(t *testing.T) {
	texts := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Text string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		texts <- body.Text
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer server.Close()
	c := config.Defaults()
	c.Notify.Telegram.StormThreshold = 2
	c.Notify.Telegram.StormWindow = time.Hour
	n, _ := New(c)
	n.URL = server.URL
	n.chat.rate = 1000
	in := make(chan model.Alert, 3)
	in <- model.Alert{Signal: model.RawSignal{RuleID: "test", Event: model.MarketEvent{Symbol: "BTCUSDT"}}}
	in <- model.Alert{Signal: model.RawSignal{RuleID: "test", Event: model.MarketEvent{Symbol: "ETHUSDT"}}}
	in <- model.Alert{System: "helius: parser paused"}
	close(in)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	n.Run(ctx, in)
	if len(texts) != 2 {
		t.Fatalf("messages = %d", len(texts))
	}
	storm, system := <-texts, <-texts
	if !strings.Contains(storm, "2 alerts") || strings.Contains(storm, "SYSTEM") {
		t.Fatalf("storm text = %s", storm)
	}
	if !strings.Contains(system, "Surveil SYSTEM") || !strings.Contains(system, "parser paused") {
		t.Fatalf("system text = %s", system)
	}
}

func TestLogOnlyDeliveryUpdatesHealthCounters(t *testing.T) {
	c := config.Defaults()
	c.Notify.Telegram.Enabled = false
	n, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.send(context.Background(), "log-only"); err != nil {
		t.Fatal(err)
	}
	if n.Sent.Load() != 1 || n.LastSent.Load() == 0 || n.Failed.Load() != 0 {
		t.Fatal("log-only delivery is absent from health counters")
	}
}
