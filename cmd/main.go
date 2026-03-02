package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/coder-trader/goexclient/exchange/deribit"
	pb "github.com/coder-trader/goexclient/gen/go"
	"github.com/joho/godotenv"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})))

	if err := godotenv.Load(); err != nil {
		slog.Warn("no .env file found")
	}

	ctx := context.Background()

	creds := deribit.Credentials{
		ClientID:     os.Getenv("DERIBIT_1_KEY"),
		ClientSecret: os.Getenv("DERIBIT_1_SECRET"),
	}

	gw := deribit.NewGateway(ctx, false, creds)

	// Allow time to connect and authenticate
	time.Sleep(10 * time.Second)

	order := &pb.Order{
		Symbol:   "BTC-PERPETUAL",
		Side:     pb.Side_BUY,
		Type:     pb.OrderType_LIMIT,
		Price:    66500.0,
		Quantity: 10,
	}

	status, err := gw.PlaceOrder(order)
	if err != nil {
		slog.Error("failed to place order", "err", err)
		os.Exit(1)
	}

	slog.Info("order placed", "status", status)
}
