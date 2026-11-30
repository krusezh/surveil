package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReloadPublishesOnlyValidDynamicChanges(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte("notify:\n  telegram:\n    enabled: false\n"+body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("markets:\n  crypto:\n    symbols: [BTCUSDT]\n")
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	store := NewStore(c)
	write("markets:\n  crypto:\n    symbols: [ETHUSDT]\n")
	if err := store.Reload(path); err != nil {
		t.Fatal(err)
	}
	accepted := store.Load()
	if accepted.Revision != 2 || accepted.Config.Markets.Crypto.Symbols[0] != "ETHUSDT" {
		t.Fatalf("snapshot = %+v", accepted)
	}
	for _, invalid := range []string{
		"server:\n  listen_addr: 0.0.0.0:9999\n",
		"unknown_field: true\n",
		"pipeline:\n  quotes: 0\n",
	} {
		write(invalid)
		if err := store.Reload(path); err == nil || store.Load() != accepted {
			t.Fatalf("invalid reload published: %s", invalid)
		}
	}
}

func TestStockLimitIncludesAnchorAndIEXVolumeCapability(t *testing.T) {
	c := Defaults()
	c.Notify.Telegram.Enabled = false
	c.Markets.USStock.Enabled = true
	c.Markets.USStock.Provider = "alpaca"
	c.Secrets.AlpacaKey, c.Secrets.AlpacaSecret = "test", "test"
	for i := range 30 {
		c.Markets.USStock.Symbols = append(c.Markets.USStock.Symbols, string(rune('A'+i)))
	}
	if err := c.Validate(); err == nil {
		t.Fatal("31 subscriptions including SPY accepted")
	}
	c.Markets.USStock.Symbols = []string{"SPY"}
	c.Rules = []Rule{{ID: "volume", Market: "us_stock", Type: "volume", Window: time.Minute, MinVolume: 1}}
	if err := c.Validate(); err == nil {
		t.Fatal("consolidated IEX volume rule accepted")
	}
}
