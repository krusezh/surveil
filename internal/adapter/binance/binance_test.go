package binance

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

func TestTradeAndRollingVolumeHaveDifferentSemantics(t *testing.T) {
	for _, tc := range []struct {
		frame  string
		volume float64
		kind   model.VolumeKind
	}{
		{`{"e":"aggTrade","E":1000,"s":"BTCUSDT","p":"100","q":"2"}`, 200, model.VolumeDeltaQuote},
		{`[{"e":"24hrMiniTicker","E":1000,"s":"BTCUSDT","c":"100","q":"2000"}]`, 2000, model.VolumeRolling24hQuote},
	} {
		events, err := decode([]byte(tc.frame))
		if err != nil || len(events) != 1 || events[0].QuoteVolume != tc.volume || events[0].VolumeKind != tc.kind {
			t.Fatalf("decoded = %+v, %v", events, err)
		}
	}
}

func TestPreEpochTradeIsABadFrame(t *testing.T) {
	_, err := decode([]byte(`{"e":"aggTrade","E":-10000,"s":"BTCUSDT","p":"100","q":"2"}`))
	if err == nil || !strings.Contains(err.Error(), "epoch") {
		t.Fatalf("pre-epoch trade accepted: %v", err)
	}
}

func TestLargeWatchlistSubscribesAfterConnectingAndSkipsBadFrame(t *testing.T) {
	c := config.Defaults()
	c.Markets.Crypto.AllMarket = true
	c.Markets.Crypto.ProxyURL = "direct"
	for i := range 600 {
		c.Markets.Crypto.Symbols = append(c.Markets.Crypto.Symbols, fmt.Sprintf("TOKEN%03dUSDT", i))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" || r.URL.Path != "/stream" {
			t.Errorf("subscriptions leaked into handshake URL: %s", r.URL)
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		streams := make(map[string]bool)
		for len(streams) < 601 {
			var request struct {
				Method string   `json:"method"`
				Params []string `json:"params"`
				ID     int      `json:"id"`
			}
			if err := wsjson.Read(r.Context(), conn, &request); err != nil {
				t.Error(err)
				return
			}
			if request.Method != "SUBSCRIBE" || len(request.Params) > 200 {
				t.Errorf("unexpected subscription: %+v", request)
			}
			for _, stream := range request.Params {
				streams[stream] = true
			}
			if err := wsjson.Write(r.Context(), conn, map[string]any{"result": nil, "id": request.ID}); err != nil {
				t.Error(err)
				return
			}
		}
		for _, data := range []string{`{invalid`, `{"stream":"!miniTicker@arr","data":[{"e":"24hrMiniTicker","E":1000,"s":"BTCUSDT","c":"100","q":"2000"}]}`} {
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(data)); err != nil {
				t.Error(err)
				return
			}
		}
		_, _, _ = conn.Read(r.Context())
	}))
	defer server.Close()
	c.Markets.Crypto.SpotURL = strings.Replace(server.URL, "http", "ws", 1) + "/stream"
	a, err := New(config.NewStore(c), false)
	if err != nil {
		t.Fatal(err)
	}
	quotes := make(chan model.MarketEvent, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx, &adapter.EventSink{Quotes: quotes}, nil) }()
	select {
	case ev := <-quotes:
		if ev.Symbol != "BTCUSDT" || ev.Epoch != 1 || a.Health().BadFrames != 1 {
			t.Fatalf("bad frame reset or blocked the stream: %+v %+v", ev, a.Health())
		}
	case <-ctx.Done():
		t.Fatal("large watchlist did not receive data")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("adapter did not stop")
	}
}
