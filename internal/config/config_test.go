package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

func TestValidateEndpointsAndProxies(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"telegram proxy", func(c *Config) { c.Notify.Telegram.ProxyURL = "socks5://localhost:1080" }},
		{"crypto proxy", func(c *Config) { c.Markets.Crypto.ProxyURL = "localhost:8080" }},
		{"stock proxy", func(c *Config) { c.Markets.USStock.ProxyURL = "http://" }},
		{"solana proxy", func(c *Config) { c.Markets.Solana.ProxyURL = "bad%url" }},
		{"spot endpoint", func(c *Config) { c.Markets.Crypto.SpotURL = "https://example.test/stream" }},
		{"futures endpoint", func(c *Config) { c.Markets.Crypto.FuturesURL = "wss:///stream" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Defaults()
			c.Notify.Telegram.Enabled = false
			tc.change(&c)
			if err := c.Validate(); err == nil {
				t.Fatal("invalid endpoint accepted")
			}
		})
	}
}

func TestSolanaRequiresWalletsOnlyForWalletMonitoring(t *testing.T) {
	c := Defaults()
	c.Notify.Telegram.Enabled = false
	c.Markets.Solana.Enabled = true
	c.Secrets.Helius = "test-key"
	if err := c.Validate(); err == nil {
		t.Fatal("source with no wallets or migrations accepted")
	}
	c.Markets.Solana.PumpPortal = true
	if err := c.Validate(); err != nil {
		t.Fatalf("migration-only configuration rejected: %v", err)
	}
	c.Rules = []Rule{{ID: "wallets", Market: "solana", Type: "smart_money", Window: time.Minute, MinWallets: 2}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "wallets") {
		t.Fatalf("empty smart-money watchlist accepted: %v", err)
	}
	c.Markets.Solana.Wallets = []string{"watched"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyStockCalendarWarnsOnlyWhenEnabled(t *testing.T) {
	c := Defaults()
	if len(c.Warnings()) != 0 {
		t.Fatal("disabled stock source warned")
	}
	c.Markets.USStock.Enabled = true
	if len(c.Warnings()) != 1 {
		t.Fatal("empty active holiday list did not warn")
	}
	c.Markets.USStock.Holidays = []string{"2026-12-25"}
	if len(c.Warnings()) != 0 {
		t.Fatal("configured holiday list warned")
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

func TestWalletReloadKeepsSourceTopologyStable(t *testing.T) {
	t.Setenv("HELIUS_API_KEY", "fixture-key")
	for _, tc := range []struct {
		before, after string
		valid         bool
	}{
		{"[]", "[A]", false},
		{"[A]", "[]", false},
		{"[A]", "[B]", true},
	} {
		path := filepath.Join(t.TempDir(), "reload.yaml")
		write := func(wallets string) {
			t.Helper()
			body := fmt.Sprintf("notify:\n  telegram:\n    enabled: false\nmarkets:\n  solana:\n    enabled: true\n    pumpportal: true\n    wallets: %s\n", wallets)
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
		}
		write(tc.before)
		c, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		store := NewStore(c)
		write(tc.after)
		err = store.Reload(path)
		if (err == nil) != tc.valid || (store.Load().Revision == 2) != tc.valid {
			t.Fatalf("wallets %s -> %s: revision=%d error=%v", tc.before, tc.after, store.Load().Revision, err)
		}
	}
}
