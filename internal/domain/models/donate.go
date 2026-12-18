package models

import "github.com/shopspring/decimal"

type Donate struct {
	TxHash           string          `json:"tx_hash"`
	MerchantAddress  string          `json:"merchant_address"`
	RecipientAddress string          `json:"recipient_address"`
	Amount           decimal.Decimal `json:"amount"`
}
