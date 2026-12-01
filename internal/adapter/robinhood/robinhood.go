package robinhood

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/krusezh/surveil/internal/adapter"
	"github.com/krusezh/surveil/internal/config"
	"github.com/krusezh/surveil/internal/model"
)

const swapTopic = "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"

const decimalsSelector = "0x313ce567"

type Adapter struct {
	*adapter.State
	store  *config.Store
	client *http.Client
	pools  map[string]poolMeta
}

type poolMeta struct {
	symbol        string
	poolID        string
	token0        string
	token1        string
	manager       string
	decimals0     int
	decimals1     int
	quoteIsToken0 bool
}

func New(store *config.Store) (*Adapter, error) {
	c := store.Load().Config
	client, err := adapter.HTTPClient(c.Markets.Robinhood.ProxyURL)
	if err != nil {
		return nil, err
	}
	return &Adapter{
		State:  &adapter.State{ID: "robinhood", MarketKind: model.Robinhood},
		store:  store,
		client: client,
	}, nil
}

func (a *Adapter) Run(ctx context.Context, sink *adapter.EventSink, reset <-chan struct{}) error {
	defer a.client.CloseIdleConnections()
	return adapter.RunWS(ctx, a.State, reset, func() string {
		c := a.store.Load().Config
		endpoint, err := withKey(c.Markets.Robinhood.WSURL, c.Secrets.Alchemy)
		if err != nil {
			return c.Markets.Robinhood.WSURL
		}
		return endpoint
	}, a.client, func(ctx context.Context, conn *websocket.Conn) error {
		if err := a.prepare(ctx); err != nil {
			return err
		}
		return a.subscribe(ctx, conn)
	}, func(ctx context.Context, data []byte) error {
		ev, ok, err := decodeFrame(data, a.pools, time.Now())
		if err != nil || !ok {
			return err
		}
		sink.Emit(ctx, a.State, ev)
		return nil
	})
}

func (a *Adapter) prepare(ctx context.Context) error {
	c := a.store.Load().Config.Markets.Robinhood
	key := a.store.Load().Config.Secrets.Alchemy
	endpoint, err := withKey(c.WSURL, key)
	if err != nil {
		return err
	}
	rpc, err := httpURL(endpoint)
	if err != nil {
		return err
	}
	quote := strings.ToLower(c.Quote)
	manager := strings.ToLower(c.Manager)
	decimals := map[string]int{}
	pools := make(map[string]poolMeta, len(c.Pools))
	for _, pool := range c.Pools {
		token0, token1 := strings.ToLower(pool.Token0), strings.ToLower(pool.Token1)
		for _, token := range []string{token0, token1} {
			if _, ok := decimals[token]; ok {
				continue
			}
			n, err := ethDecimals(ctx, a.client, rpc, token)
			if err != nil {
				return err
			}
			decimals[token] = n
		}
		pools[strings.ToLower(pool.PoolID)] = poolMeta{
			symbol: pool.Symbol, poolID: strings.ToLower(pool.PoolID), token0: token0, token1: token1,
			manager: manager, decimals0: decimals[token0], decimals1: decimals[token1],
			quoteIsToken0: token0 == quote,
		}
	}
	if len(pools) == 0 {
		return &adapter.SubscriptionError{Message: "robinhood requires monitored pools"}
	}
	a.pools = pools
	return nil
}

func (a *Adapter) subscribe(ctx context.Context, conn *websocket.Conn) error {
	c := a.store.Load().Config.Markets.Robinhood
	ids := make([]string, 0, len(c.Pools))
	for _, pool := range c.Pools {
		ids = append(ids, strings.ToLower(pool.PoolID))
	}
	if err := wsjson.Write(ctx, conn, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "eth_subscribe",
		"params": []any{"logs", map[string]any{
			"address": strings.ToLower(c.Manager),
			"topics":  []any{swapTopic, ids},
		}},
	}); err != nil {
		return err
	}
	var ack struct {
		Result string `json:"result"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := wsjson.Read(ctx, conn, &ack); err != nil {
		return err
	}
	if ack.Error != nil {
		return &adapter.SubscriptionError{Message: "Alchemy subscription rejected: " + ack.Error.Message}
	}
	if ack.Result == "" {
		return &adapter.SubscriptionError{Message: "Alchemy subscription rejected: empty result"}
	}
	return nil
}

func ethDecimals(ctx context.Context, client *http.Client, endpoint, token string) (int, error) {
	var resp struct {
		Result string `json:"result"`
		Error  *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	err := adapter.JSON(ctx, client, http.MethodPost, endpoint, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "eth_call",
		"params": []any{
			map[string]string{"to": token, "data": decimalsSelector},
			"latest",
		},
	}, &resp)
	if err != nil {
		return 0, err
	}
	if resp.Error != nil {
		return 0, &adapter.SubscriptionError{Message: "robinhood decimals " + token + ": " + resp.Error.Message}
	}
	raw := strings.TrimPrefix(resp.Result, "0x")
	n, ok := new(big.Int).SetString(raw, 16)
	if !ok || n.Sign() < 0 || !n.IsUint64() || n.Uint64() > 255 {
		return 0, &adapter.SubscriptionError{Message: "robinhood decimals " + token + ": bad result"}
	}
	return int(n.Uint64()), nil
}

func withKey(raw, key string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "ws" && u.Scheme != "wss") {
		return "", fmt.Errorf("markets.robinhood.ws_url must be a WS(S) URL without a query or fragment")
	}
	if key == "" {
		return "", fmt.Errorf("ALCHEMY_API_KEY is required")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/" + url.PathEscape(key)
	return u.String(), nil
}

func httpURL(wsEndpoint string) (string, error) {
	u, err := url.Parse(wsEndpoint)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "wss":
		u.Scheme = "https"
	case "ws":
		u.Scheme = "http"
	default:
		return "", fmt.Errorf("markets.robinhood.ws_url must be a WS(S) URL")
	}
	return u.String(), nil
}

func decodeSwap(frame []byte, meta poolMeta, at time.Time) (model.MarketEvent, bool, error) {
	return decodeFrame(frame, map[string]poolMeta{strings.ToLower(meta.poolID): meta}, at)
}

func decodeFrame(frame []byte, pools map[string]poolMeta, at time.Time) (model.MarketEvent, bool, error) {
	var msg struct {
		Method string `json:"method"`
		Params struct {
			Result json.RawMessage `json:"result"`
		} `json:"params"`
	}
	if err := json.Unmarshal(frame, &msg); err != nil {
		return model.MarketEvent{}, false, err
	}
	if msg.Method != "eth_subscription" {
		return model.MarketEvent{}, false, nil
	}
	var lg struct {
		Address         string   `json:"address"`
		Topics          []string `json:"topics"`
		Data            string   `json:"data"`
		TransactionHash string   `json:"transactionHash"`
		Removed         bool     `json:"removed"`
	}
	if err := json.Unmarshal(msg.Params.Result, &lg); err != nil {
		return model.MarketEvent{}, false, err
	}
	if lg.Removed {
		return model.MarketEvent{}, false, nil
	}
	if len(lg.Topics) < 2 || !strings.EqualFold(lg.Topics[0], swapTopic) {
		return model.MarketEvent{}, false, fmt.Errorf("not a uniswap v4 swap")
	}
	meta, ok := pools[strings.ToLower(lg.Topics[1])]
	if !ok {
		return model.MarketEvent{}, false, fmt.Errorf("unknown pool %s", lg.Topics[1])
	}
	if !strings.EqualFold(lg.Address, meta.manager) {
		return model.MarketEvent{}, false, fmt.Errorf("swap from unexpected manager")
	}
	words, err := abiWords(lg.Data)
	if err != nil {
		return model.MarketEvent{}, false, err
	}
	amount0, amount1 := int256(words[0]), int256(words[1])
	price, err := quotePerToken(new(big.Int).SetBytes(words[2]), meta.decimals0, meta.decimals1, meta.quoteIsToken0)
	if err != nil {
		return model.MarketEvent{}, false, err
	}
	return model.MarketEvent{
		Symbol: lgSymbol(meta), Currency: "USDG", Price: price,
		QuoteVolume: quoteVolume(amount0, amount1, meta.decimals0, meta.decimals1, meta.quoteIsToken0),
		VolumeKind:  model.VolumeDeltaQuote, EventTime: at,
		OnChain: &model.OnChainMeta{TxSignature: lg.TransactionHash},
	}, true, nil
}

func lgSymbol(meta poolMeta) string { return meta.symbol }

func abiWords(data string) ([][]byte, error) {
	raw, err := hex.DecodeString(strings.TrimPrefix(data, "0x"))
	if err != nil {
		return nil, fmt.Errorf("swap data: %w", err)
	}
	if len(raw) < 32*6 {
		return nil, fmt.Errorf("swap data is short")
	}
	words := make([][]byte, 6)
	for i := range words {
		words[i] = raw[i*32 : (i+1)*32]
	}
	return words, nil
}

func int256(word []byte) *big.Int {
	n := new(big.Int).SetBytes(word)
	if len(word) > 0 && word[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(word)*8)))
	}
	return n
}

func quotePerToken(sqrt *big.Int, dec0, dec1 int, quoteIsToken0 bool) (float64, error) {
	if sqrt.Sign() <= 0 {
		return 0, fmt.Errorf("sqrt price is zero")
	}
	ratio := new(big.Float).SetPrec(256)
	ratio.Quo(
		new(big.Float).SetPrec(256).SetInt(new(big.Int).Mul(sqrt, sqrt)),
		new(big.Float).SetPrec(256).SetInt(new(big.Int).Lsh(big.NewInt(1), 192)),
	)
	human := new(big.Float).SetPrec(256).Mul(ratio, pow10(dec0))
	human.Quo(human, pow10(dec1))
	if quoteIsToken0 {
		if human.Sign() == 0 {
			return 0, fmt.Errorf("sqrt price is zero")
		}
		human = new(big.Float).SetPrec(256).Quo(new(big.Float).SetPrec(256).SetInt64(1), human)
	}
	price, _ := human.Float64()
	if price <= 0 || math.IsInf(price, 0) || math.IsNaN(price) {
		return 0, fmt.Errorf("price is not finite")
	}
	return price, nil
}

func quoteVolume(amount0, amount1 *big.Int, dec0, dec1 int, quoteIsToken0 bool) float64 {
	amount, decimals := amount1, dec1
	if quoteIsToken0 {
		amount, decimals = amount0, dec0
	}
	value := new(big.Float).SetPrec(256).Quo(
		new(big.Float).SetPrec(256).SetInt(new(big.Int).Abs(amount)),
		pow10(decimals),
	)
	out, _ := value.Float64()
	if math.IsInf(out, 0) || math.IsNaN(out) {
		return 0
	}
	return out
}

func pow10(n int) *big.Float {
	if n < 0 {
		n = 0
	}
	return new(big.Float).SetPrec(256).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil))
}
