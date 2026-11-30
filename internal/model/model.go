package model

import "time"

type Market string

const (
	Crypto  Market = "crypto"
	USStock Market = "us_stock"
	AShare  Market = "a_share"
	Solana  Market = "solana"
)

type VolumeKind uint8

const (
	VolumeDeltaQuote VolumeKind = iota
	VolumeCumDayQuote
	VolumeRolling24hQuote
)

type EventType uint8

const (
	EventQuote EventType = iota
	EventSmartMoneyBuy
	EventLaunchpadMigration
)

type MarketEvent struct {
	Market      Market
	SourceID    string
	Epoch       uint64
	Symbol      string
	Currency    string
	Price       float64
	QuoteVolume float64
	VolumeKind  VolumeKind
	EventTime   time.Time
	RecvTime    time.Time
	Type        EventType
	OnChain     *OnChainMeta
}

type OnChainMeta struct {
	TxSignature string
	Wallet      string
	AmountUSD   *float64
	Launchpad   string
}

type RawSignal struct {
	Event         MarketEvent
	RuleID        string
	Direction     string
	ChangePercent float64
	WindowVolume  float64
	VolumeRatio   float64
	WalletCount   int
}

type Metrics struct {
	OpenInterest *float64
	FundingRate  *float64
	MarketCap    *float64
	LiquidityUSD *float64
	Statuses     []string
	Blocked      bool
}

type Alert struct {
	Signal  RawSignal
	Metrics Metrics
	System  string
}
