package adapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/krusezh/surveil/internal/model"
)

func TestQuoteOverflowInvalidatesDeltaEpoch(t *testing.T) {
	q := make(chan model.MarketEvent, 1)
	reports := 0
	sink := &EventSink{Quotes: q, Report: func(string, string) { reports++ }}
	state := &State{ID: "test"}
	state.Begin()
	sink.Emit(context.Background(), state, model.MarketEvent{VolumeKind: model.VolumeDeltaQuote})
	old := state.Generation.Load()
	sink.Emit(context.Background(), state, model.MarketEvent{VolumeKind: model.VolumeDeltaQuote})
	if state.Generation.Load() == old || sink.DroppedQuotes.Load() != 1 || reports != 1 {
		t.Fatal("delta loss was not made visible")
	}
}

func TestWebSocketSkipsBadFrameAndJoinsOnCancellation(t *testing.T) {
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer close(closed)
		defer conn.CloseNow()
		for _, data := range []string{`{invalid`, `{}`} {
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(data)); err != nil {
				t.Error(err)
				return
			}
		}
		_, _, _ = conn.Read(r.Context())
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	state := &State{ID: "test"}
	var validEpoch uint64
	err := RunWS(ctx, state, nil, func() string { return strings.Replace(server.URL, "http", "ws", 1) },
		server.Client(), func(context.Context, *websocket.Conn) error { return nil },
		func(_ context.Context, data []byte) error {
			var frame struct{}
			if err := json.Unmarshal(data, &frame); err != nil {
				return err
			}
			validEpoch = state.Generation.Load()
			cancel()
			return nil
		})
	if err == nil || state.Health().Connected || state.BadFrames.Load() != 1 || validEpoch != 1 || state.Health().ReconnectCount != 0 {
		t.Fatalf("connection did not stop: %v", err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("server connection leaked")
	}
}

func TestRejectedSubscriptionStopsInsteadOfRetrying(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		if err := conn.Write(r.Context(), websocket.MessageText, []byte(`{"error":"subscription limit"}`)); err != nil {
			t.Error(err)
		}
		_, _, _ = conn.Read(r.Context())
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	state := &State{ID: "test"}
	err := RunWS(ctx, state, nil, func() string { return strings.Replace(server.URL, "http", "ws", 1) },
		server.Client(), func(context.Context, *websocket.Conn) error { return nil },
		func(context.Context, []byte) error { return &SubscriptionError{Message: "subscription limit"} })
	var rejected *SubscriptionError
	if !errors.As(err, &rejected) || state.Health().ReconnectCount != 0 {
		t.Fatalf("rejection was retried or lost: %v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestHTTPDiagnosticsPreserveCauseWithoutCredentials(t *testing.T) {
	root := errors.New("TLS handshake timeout")
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("%s: %w", r.URL, root)
	})}
	endpoint := "https://user:proxy-secret@example.test/bot123456789:telegram-secret/send?api-key=helius-secret&token=finnhub-secret"
	var response any
	err := JSON(context.Background(), client, "POST", endpoint, nil, &response)
	if !errors.Is(err, root) || !strings.Contains(err.Error(), root.Error()) {
		t.Fatalf("transport cause lost: %v", err)
	}
	for _, secret := range []string{"proxy-secret", "123456789", "telegram-secret", "helius-secret", "finnhub-secret"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatal("request diagnostic contains a credential")
		}
	}
}

func TestWebSocketDialRetainsHTTPStatusWithoutURLKey(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnavailableForLegalReasons)
	}))
	defer server.Close()
	endpoint := strings.Replace(server.URL, "http", "ws", 1) + "/?token=fixture-key"
	err := session(context.Background(), &State{ID: "test"}, nil, endpoint, server.Client(),
		func(context.Context, *websocket.Conn) error { return nil }, func(context.Context, []byte) error { return nil })
	if err == nil {
		t.Fatal("failed upgrade accepted")
	}
	safe := Sanitize(err, endpoint).Error()
	if !strings.Contains(safe, "451") || strings.Contains(safe, "fixture-key") {
		t.Fatalf("unsafe or uninformative dial error: %s", safe)
	}
}

func TestPathAPIKeyIsRedacted(t *testing.T) {
	endpoint := "wss://robinhood-mainnet.g.alchemy.com/v2/fixture-alchemy-key"
	safe := Sanitize(fmt.Errorf("dial %s failed", endpoint), endpoint).Error()
	if strings.Contains(safe, "fixture-alchemy-key") {
		t.Fatalf("path credential leaked: %s", safe)
	}
}
