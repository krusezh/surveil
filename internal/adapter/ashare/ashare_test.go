package ashare

import (
	"strings"
	"testing"
	"time"

	"surveil/internal/model"
)

func TestTencentCumulativeTurnoverUnits(t *testing.T) {
	fields := make([]string, 38)
	fields[3], fields[30], fields[37] = "1465.50", "20261130150000", "700797"
	loc, _ := time.LoadLocation("Asia/Shanghai")
	events := parseTencent(`v_sh600519="`+strings.Join(fields, "~")+`";`, loc)
	if len(events) != 1 || events[0].Symbol != "sh600519" || events[0].QuoteVolume != 7007970000 ||
		events[0].VolumeKind != model.VolumeCumDayQuote || events[0].EventTime.Hour() != 15 {
		t.Fatalf("snapshot = %+v", events)
	}
}
