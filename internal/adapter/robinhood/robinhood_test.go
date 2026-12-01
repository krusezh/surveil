package robinhood

import (
	"context"
	"encoding/json"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

const (
	testKey     = "fixture-alchemy-key"
	testManager = "0x8366a39cc670b4001a1121b8f6a443a643e40951"
	testQuote   = "0x5fc5360d0400a0fd4f2af552add042d716f1d168"
	testStock   = "0xaf3d76f1834a1d425780943c99ea8a608f8a93f9"
	testPool    = "0xc748f4671a867db48b552f6b7650bf3255e05f80f00e3f7aad1b17ccb7898fdb"
	testTx      = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

func TestSwapPriceIsQuotePerToken(t *testing.T) {
	at := time.Unix(1_700_000_000, 0)
	for _, tc := range []struct {
		name                 string
		token0, token1       string
		decimals0, decimals1 int
		quoteIsToken0        bool
	}{
		{"stock is token0", testStock, testQuote, 18, 6, false},
		{"stock is token1", testQuote, testStock, 6, 18, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := rawRatio(tc.quoteIsToken0, tc.decimals0, tc.decimals1)
			amount0, amount1 := big.NewInt(1), big.NewInt(1000*1_000_000)
			if tc.quoteIsToken0 {
				amount0, amount1 = big.NewInt(1000*1_000_000), big.NewInt(1)
			}
			frame := logFrame(testPool, sqrtPriceX96(raw), amount0, amount1, false)
			ev, ok, err := decodeSwap(frame, metaFor(tc.token0, tc.token1, tc.decimals0, tc.decimals1), at)
			if err != nil || !ok {
				t.Fatalf("decode = %v, %v", ok, err)
			}
			if ev.Symbol != "AAPL" || ev.Currency != "USDG" || ev.VolumeKind != model.VolumeDeltaQuote {
				t.Fatalf("event identity = %+v", ev)
			}
			if math.Abs(ev.Price-200) > 1e-6 || math.Abs(ev.QuoteVolume-1000) > 1e-6 {
				t.Fatalf("price=%v volume=%v", ev.Price, ev.QuoteVolume)
			}
			if !ev.EventTime.Equal(at) || ev.OnChain == nil || ev.OnChain.TxSignature != testTx {
				t.Fatalf("time or tx = %+v", ev)
			}
		})
	}
}

func TestRemovedAndForeignLogsDoNotBecomeQuotes(t *testing.T) {
	meta := metaFor(testStock, testQuote, 18, 6)
	raw := rawRatio(false, 18, 6)
	removed := logFrame(testPool, sqrtPriceX96(raw), big.NewInt(1), big.NewInt(1), true)
	if _, ok, err := decodeSwap(removed, meta, time.Unix(1, 0)); err != nil || ok {
		t.Fatalf("removed log emitted: ok=%v err=%v", ok, err)
	}
	foreign := logFrame("0x"+strings.Repeat("ab", 32), sqrtPriceX96(raw), big.NewInt(1), big.NewInt(1), false)
	if _, _, err := decodeSwap(foreign, meta, time.Unix(1, 0)); err == nil {
		t.Fatal("unknown pool accepted")
	}
}

func TestSubscriptionRejectsAndOneSwapIsDelivered(t *testing.T) {
	raw := rawRatio(false, 18, 6)
	var sawKey atomic.Bool
	var reject atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/"+testKey) {
			t.Errorf("API key path = %s", r.URL.Path)
		} else {
			sawKey.Store(true)
		}
		if r.Method == http.MethodPost {
			var req struct {
				Params []json.RawMessage `json:"params"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Params) == 0 {
				t.Errorf("eth_call: %v", err)
				http.Error(w, "bad", http.StatusBadRequest)
				return
			}
			var call struct {
				To string `json:"to"`
			}
			if err := json.Unmarshal(req.Params[0], &call); err != nil {
				t.Error(err)
				return
			}
			decimals := 18
			if strings.EqualFold(call.To, testQuote) {
				decimals = 6
			}
			word := make([]byte, 32)
			word[31] = byte(decimals)
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "result": "0x" + hexBytes(word)})
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		_, data, err := conn.Read(r.Context())
		if err != nil {
			t.Error(err)
			return
		}
		var sub struct {
			Method string            `json:"method"`
			Params []json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(data, &sub); err != nil || sub.Method != "eth_subscribe" {
			t.Errorf("subscribe = %s", data)
			return
		}
		var filter struct {
			Address string            `json:"address"`
			Topics  []json.RawMessage `json:"topics"`
		}
		var pools []string
		if len(sub.Params) != 2 || json.Unmarshal(sub.Params[1], &filter) != nil || len(filter.Topics) != 2 || json.Unmarshal(filter.Topics[1], &pools) != nil || !strings.EqualFold(filter.Address, testManager) || len(pools) != 1 || pools[0] != testPool {
			t.Errorf("filter = %s", sub.Params)
			return
		}
		if reject.Load() {
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"rejected"}}`))
			return
		}
		if err := conn.Write(r.Context(), websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":1,"result":"0xsub"}`)); err != nil {
			t.Error(err)
			return
		}
		frame := logFrame(testPool, sqrtPriceX96(raw), big.NewInt(1), big.NewInt(1000*1_000_000), false)
		if err := conn.Write(r.Context(), websocket.MessageText, frame); err != nil {
			t.Error(err)
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()

	run := func() (model.MarketEvent, error) {
		c := enabledConfig(strings.Replace(server.URL, "http", "ws", 1))
		a, err := New(config.NewStore(c))
		if err != nil {
			return model.MarketEvent{}, err
		}
		quotes := make(chan model.MarketEvent, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- a.Run(ctx, &adapter.EventSink{Quotes: quotes, Report: func(string, string) {}}, nil)
		}()
		if reject.Load() {
			err := <-done
			cancel()
			return model.MarketEvent{}, err
		}
		select {
		case ev := <-quotes:
			cancel()
			<-done
			return ev, nil
		case err := <-done:
			return model.MarketEvent{}, err
		case <-ctx.Done():
			return model.MarketEvent{}, ctx.Err()
		}
	}
	ev, err := run()
	if err != nil || !sawKey.Load() || math.Abs(ev.Price-200) > 1e-6 || ev.Symbol != "AAPL" {
		t.Fatalf("delivered = %+v, key=%v, err=%v", ev, sawKey.Load(), err)
	}
	reject.Store(true)
	_, err = run()
	if err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("subscription rejection swallowed: %v", err)
	}
}

func enabledConfig(ws string) config.Config {
	c := config.Defaults()
	c.Notify.Telegram.Enabled = false
	c.Secrets.Alchemy = testKey
	c.Markets.Robinhood.Enabled = true
	c.Markets.Robinhood.ProxyURL = "direct"
	c.Markets.Robinhood.WSURL = ws
	c.Markets.Robinhood.Manager = testManager
	c.Markets.Robinhood.Quote = testQuote
	c.Markets.Robinhood.Pools = []config.RobinhoodPool{{
		Symbol: "AAPL", PoolID: testPool, Token0: testStock, Token1: testQuote,
	}}
	return c
}

func metaFor(token0, token1 string, dec0, dec1 int) poolMeta {
	return poolMeta{
		symbol: "AAPL", poolID: testPool, token0: token0, token1: token1,
		decimals0: dec0, decimals1: dec1, manager: testManager,
		quoteIsToken0: strings.EqualFold(token0, testQuote),
	}
}

func rawRatio(quoteIsToken0 bool, dec0, dec1 int) *big.Rat {
	human := big.NewRat(200, 1)
	if quoteIsToken0 {
		human = big.NewRat(1, 200)
	}
	num := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(dec1)), nil)
	den := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(dec0)), nil)
	return new(big.Rat).Mul(human, new(big.Rat).SetFrac(num, den))
}

func sqrtPriceX96(token1OverToken0 *big.Rat) *big.Int {
	s := new(big.Float).SetPrec(256).SetRat(token1OverToken0)
	s.Sqrt(s)
	s.Mul(s, new(big.Float).SetPrec(256).SetInt(new(big.Int).Lsh(big.NewInt(1), 96)))
	out, _ := s.Int(nil)
	return out
}

func logFrame(pool string, sqrt, amount0, amount1 *big.Int, removed bool) []byte {
	words := [][]byte{signedWord(amount0), signedWord(amount1), unsignedWord(sqrt), unsignedWord(big.NewInt(0)), signedWord(big.NewInt(0)), unsignedWord(big.NewInt(0))}
	var data []byte
	for _, word := range words {
		data = append(data, word...)
	}
	frame := map[string]any{
		"jsonrpc": "2.0",
		"method":  "eth_subscription",
		"params": map[string]any{
			"subscription": "0xsub",
			"result": map[string]any{
				"address":         testManager,
				"topics":          []string{swapTopic, pool, "0x" + strings.Repeat("11", 32)},
				"data":            "0x" + hexBytes(data),
				"transactionHash": testTx,
				"removed":         removed,
			},
		},
	}
	out, _ := json.Marshal(frame)
	return out
}

func signedWord(n *big.Int) []byte {
	word := make([]byte, 32)
	if n.Sign() < 0 {
		mod := new(big.Int).Lsh(big.NewInt(1), 256)
		n = new(big.Int).Add(mod, n)
	}
	b := n.Bytes()
	copy(word[32-len(b):], b)
	return word
}

func unsignedWord(n *big.Int) []byte { return signedWord(n) }

func hexBytes(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = digits[v>>4]
		out[i*2+1] = digits[v&0x0f]
	}
	return string(out)
}
