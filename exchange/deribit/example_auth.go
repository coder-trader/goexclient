package deribit

// This file shows example usage of the authenticated DeribitGateway with OrderParams
// Remove or rename this file as needed - it's just for reference

/*
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/coder-trader/goexclient/exchange/deribit"
)

func main() {
	ctx := context.Background()

	// Get credentials from environment variables
	creds := deribit.Credentials{
		ClientID:     os.Getenv("DERIBIT_CLIENT_ID"),
		ClientSecret: os.Getenv("DERIBIT_CLIENT_SECRET"),
	}

	// Create gateway (connects and authenticates automatically)
	gw := deribit.NewGateway(ctx, true, creds).(*deribit.DeribitGateway) // true = testnet

	// Give it a moment to connect and authenticate
	time.Sleep(2 * time.Second)

	// Example 1: Market Buy Order
	marketOrder := deribit.OrderParams{
		InstrumentName: "ETH-PERPETUAL",
		Amount:         40,
		Type:           "market",
		Label:          "market0000234",
	}

	resp, err := gw.Buy(marketOrder)
	if err != nil {
		log.Printf("Market buy failed: %v", err)
	} else {
		log.Printf("Market buy success: Order ID %s, State: %s",
			resp.Order.OrderID, resp.Order.OrderState)
	}

	// Example 2: Limit Sell Order
	limitOrder := deribit.OrderParams{
		InstrumentName: "BTC-PERPETUAL",
		Amount:         100,
		Type:           "limit",
		Price:          50000.50,
		TimeInForce:    "good_til_cancelled",
		Label:          "limit_sell_001",
		PostOnly:       true, // Maker-only order
	}

	resp, err = gw.Sell(limitOrder)
	if err != nil {
		log.Printf("Limit sell failed: %v", err)
	} else {
		log.Printf("Limit sell success: Order ID %s, State: %s",
			resp.Order.OrderID, resp.Order.OrderState)
	}

	// Example 3: Stop Loss Order
	stopOrder := deribit.OrderParams{
		InstrumentName: "BTC-PERPETUAL",
		Amount:         50,
		Type:           "stop_market",
		StopPrice:      48000,
		Trigger:        "mark_price",
		ReduceOnly:     true, // Only reduce position
		Label:          "stop_loss_001",
	}

	resp, err = gw.Sell(stopOrder)
	if err != nil {
		log.Printf("Stop loss failed: %v", err)
	} else {
		log.Printf("Stop loss success: Order ID %s", resp.Order.OrderID)
	}

	// Keep running
	select {}
}
*/
