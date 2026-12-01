package solana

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

	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

func sampleTransaction(t *testing.T) Transaction {
	t.Helper()
	var tx Transaction
	if err := json.Unmarshal([]byte(`{
		"signature":"tx","type":"SWAP","timestamp":1796010000,"transactionError":null,
		"tokenTransfers":[
			{"fromUserAccount":"A","toUserAccount":"pool","mint":"`+usdc+`","tokenAmount":20},
			{"fromUserAccount":"pool","toUserAccount":"A","mint":"TOKEN","tokenAmount":2},
			{"fromUserAccount":"A","toUserAccount":"pool","mint":"TOKEN","tokenAmount":0.5},
			{"fromUserAccount":"B","toUserAccount":"pool","mint":"`+usdt+`","tokenAmount":10},
			{"fromUserAccount":"pool","toUserAccount":"B","mint":"TOKEN","tokenAmount":1}
		]}`), &tx); err != nil {
		t.Fatal(err)
	}
	return tx
}

func TestSwapNormalizesAllWatchedBuyersWithoutInventingUSD(t *testing.T) {
	tx := sampleTransaction(t)
	events := buys(tx, []string{"A", "B"})
	if len(events) != 2 || events[0].OnChain.Wallet != "A" || events[1].OnChain.Wallet != "B" ||
		*events[0].OnChain.AmountUSD != 20 || *events[1].OnChain.AmountUSD != 10 {
		t.Fatalf("buyers: %+v", events)
	}
	tx.Tokens = tx.Tokens[1:2]
	tx.Native = append(tx.Native, struct {
		From   string `json:"fromUserAccount"`
		To     string `json:"toUserAccount"`
		Amount int64  `json:"amount"`
	}{"A", "pool", 1000000})
	events = buys(tx, []string{"A"})
	if len(events) != 1 || events[0].OnChain.AmountUSD != nil {
		t.Fatal("unknown SOL/USD amount invented or buy lost")
	}
	tx.Type = "TRANSFER"
	if got := buys(tx, []string{"A"}); len(got) != 0 {
		t.Fatal("transfer treated as swap")
	}
}

func TestWebhookAuthorizationAndSignatureDedup(t *testing.T) {
	c := config.Defaults()
	c.Secrets.Webhook = "test-secret"
	c.Markets.Solana.Wallets = []string{"A", "B"}
	h, _ := NewHelius(config.NewStore(c))
	critical := make(chan model.MarketEvent, 4)
	sink := &adapter.EventSink{Critical: critical, Report: func(string, string) {}}
	txs := []Transaction{sampleTransaction(t)}
	body, _ := json.Marshal(txs)
	handler := h.Webhook(sink)
	for _, authorized := range []bool{false, true} {
		req := httptest.NewRequest("POST", "/webhooks/helius", strings.NewReader(string(body)))
		if authorized {
			req.Header.Set("Authorization", c.Secrets.Webhook)
		}
		w := httptest.NewRecorder()
		handler(w, req)
		if !authorized && w.Code != 401 || authorized && w.Code != 202 {
			t.Fatalf("authorization=%v status=%d", authorized, w.Code)
		}
	}
	h.Begin()
	accepted := <-h.hooks
	h.publish(context.Background(), sink, accepted, true)
	h.publish(context.Background(), sink, accepted, true)
	if len(critical) != 2 {
		t.Fatalf("duplicate webhook produced %d buyers", len(critical))
	}
}

func TestCreditExhaustionPausesParserAndReportsLoss(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(402)
		fmt.Fprint(w, `{"error":"monthly credit quota exhausted"}`)
	}))
	defer server.Close()
	h, _ := NewHelius(config.NewStore(config.Defaults()))
	h.ParseURL = server.URL
	h.pending <- pendingTx{signature: "first"}
	h.pending <- pendingTx{signature: "second"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reports := make(chan string, 4)
	done := make(chan error, 1)
	go func() {
		done <- h.parse(ctx, &adapter.EventSink{Report: func(_, message string) { reports <- message }})
	}()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for h.PausedUntil.Load() == 0 {
		select {
		case <-reports:
		case <-deadline.C:
			t.Fatal("quota was not handled")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("paused parser did not cancel")
	}
	if calls.Load() != 1 || h.DroppedParses.Load() != 2 || time.Until(time.Unix(h.PausedUntil.Load(), 0)) <= 0 {
		t.Fatalf("calls=%d lost=%d paused=%d", calls.Load(), h.DroppedParses.Load(), h.PausedUntil.Load())
	}
}
