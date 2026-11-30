package adapter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"surveil/internal/model"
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

func TestWebSocketReadAndCancellationJoin(t *testing.T) {
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer close(closed)
		defer conn.CloseNow()
		if err := conn.Write(r.Context(), websocket.MessageText, []byte(`{}`)); err != nil {
			t.Error(err)
			return
		}
		_, _, _ = conn.Read(r.Context())
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	state := &State{ID: "test"}
	err := RunWS(ctx, state, nil, func() string { return strings.Replace(server.URL, "http", "ws", 1) },
		server.Client(), func(context.Context, *websocket.Conn) error { return nil },
		func(context.Context, []byte) error { cancel(); return nil })
	if err == nil || state.Health().Connected {
		t.Fatalf("connection did not stop: %v", err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("server connection leaked")
	}
}
