package ashare

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/transform"
	"surveil/internal/adapter"
	"surveil/internal/calendar"
	"surveil/internal/config"
	"surveil/internal/model"
)

type Adapter struct {
	*adapter.State
	store  *config.Store
	cal    *calendar.Calendar
	client *http.Client
}

func New(store *config.Store, cal *calendar.Calendar) (*Adapter, error) {
	c := store.Load().Config.Markets.AShare
	client, err := adapter.HTTPClient(c.ProxyURL)
	return &Adapter{State: &adapter.State{ID: c.Provider, MarketKind: model.AShare}, store: store, cal: cal, client: client}, err
}

func (a *Adapter) Run(ctx context.Context, sink *adapter.EventSink, reset <-chan struct{}) error {
	defer a.client.CloseIdleConnections()
	defer a.End()
	for ctx.Err() == nil {
		now := time.Now()
		if !a.cal.Active(model.AShare, now) {
			if a.Health().Connected {
				a.End()
			}
			if err := a.wait(ctx, reset, time.Until(a.cal.NextOpen(model.AShare, now))); err != nil {
				return err
			}
			continue
		}
		if !a.Health().Connected {
			a.Begin()
		}
		c := a.store.Load().Config.Markets.AShare
		for start := 0; start < len(c.Symbols); start += 80 {
			if !a.cal.Active(model.AShare, time.Now()) {
				break
			}
			batch := c.Symbols[start:min(start+80, len(c.Symbols))]
			reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			events, err := a.fetch(reqCtx, batch)
			cancel()
			if err != nil {
				a.End()
				sink.Report(a.ID, "batch snapshot failed")
				break
			}
			a.Transport()
			for _, ev := range events {
				sink.Emit(ctx, a.State, ev)
			}
		}
		if err := a.wait(ctx, reset, c.Interval+time.Duration(rand.Int64N(int64(time.Second)))); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (a *Adapter) wait(ctx context.Context, reset <-chan struct{}, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-reset:
		a.End()
		return nil
	case <-timer.C:
		return nil
	}
}

func (a *Adapter) fetch(ctx context.Context, symbols []string) ([]model.MarketEvent, error) {
	if a.ID == "eastmoney" {
		var ids []string
		for _, symbol := range symbols {
			prefix := "0."
			if strings.HasPrefix(symbol, "sh") {
				prefix = "1."
			}
			ids = append(ids, prefix+symbol[2:])
		}
		endpoint := "https://push2.eastmoney.com/api/qt/ulist.np/get?fltt=2&invt=2&fields=f2,f6,f12,f13,f124&secids=" + url.QueryEscape(strings.Join(ids, ","))
		var data struct {
			Data struct {
				Diff []struct {
					Price  json.RawMessage `json:"f2"`
					Amount json.RawMessage `json:"f6"`
					Symbol string          `json:"f12"`
					Market int             `json:"f13"`
					Time   int64           `json:"f124"`
				} `json:"diff"`
			} `json:"data"`
		}
		if err := adapter.JSON(ctx, a.client, "GET", endpoint, nil, &data); err != nil {
			return nil, err
		}
		var out []model.MarketEvent
		for _, row := range data.Data.Diff {
			var price, amount float64
			if json.Unmarshal(row.Price, &price) != nil || json.Unmarshal(row.Amount, &amount) != nil {
				continue
			}
			prefix := "sz"
			if row.Market == 1 {
				prefix = "sh"
			}
			out = append(out, model.MarketEvent{Symbol: prefix + row.Symbol, Price: price, Currency: "CNY",
				QuoteVolume: amount, VolumeKind: model.VolumeCumDayQuote, EventTime: time.Unix(row.Time, 0)})
		}
		return out, nil
	}
	req, err := http.NewRequestWithContext(ctx, "GET", "https://qt.gtimg.cn/q="+strings.Join(symbols, ","), nil)
	if err != nil {
		return nil, err
	}
	res, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("Tencent transport failed")
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, &adapter.HTTPError{Status: res.StatusCode}
	}
	text, err := io.ReadAll(transform.NewReader(io.LimitReader(res.Body, 2<<20), simplifiedchinese.GBK.NewDecoder()))
	if err != nil {
		return nil, err
	}
	return parseTencent(string(text), a.cal.Location(model.AShare)), nil
}

func parseTencent(text string, loc *time.Location) []model.MarketEvent {
	var out []model.MarketEvent
	for _, line := range strings.Split(text, ";") {
		name, value, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		fields := strings.Split(strings.Trim(value, "\"\r\n "), "~")
		if len(fields) < 38 {
			continue
		}
		price, pErr := strconv.ParseFloat(fields[3], 64)
		amount, vErr := strconv.ParseFloat(fields[37], 64)
		at, tErr := time.ParseInLocation("20060102150405", fields[30], loc)
		if pErr != nil || vErr != nil || tErr != nil {
			continue
		}
		out = append(out, model.MarketEvent{Symbol: strings.TrimPrefix(name, "v_"), Price: price,
			QuoteVolume: amount * 10000, Currency: "CNY", VolumeKind: model.VolumeCumDayQuote, EventTime: at})
	}
	return out
}
