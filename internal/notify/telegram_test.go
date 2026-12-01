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
