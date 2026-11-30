package binance

import (
	"testing"

	"surveil/internal/model"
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
