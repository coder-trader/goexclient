package deribit

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder-trader/goexclient/exchange"
	pb "github.com/coder-trader/goexclient/gen/go"
	"github.com/coder-trader/goexclient/wsconn"
)

const (
	wsURL     = "wss://www.deribit.com/ws/api/v2"
	wsTestURL = "wss://test.deribit.com/ws/api/v2"
)

// --- JSON-RPC wire types ---

type rpcRequest struct {
	JsonRPC string `json:"jsonrpc"`
	ID      int64  `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type rpcResponse struct {
	JsonRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Method  string          `json:"method"`
	Result  json.RawMessage `json:"result,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// --- Order Types ---

// OrderParams represents the parameters for placing an order on Deribit.
type OrderParams struct {
	InstrumentName string  `json:"instrument_name"`         // Required: e.g., "BTC-PERPETUAL", "ETH-PERPETUAL"
	Amount         float64 `json:"amount"`                  // Required: order size (in USD for perpetual futures, in base currency for options)
	Type           string  `json:"type"`                    // Required: "limit", "market", "stop_limit", "stop_market"
	Label          string  `json:"label,omitempty"`         // Optional: user-defined label (max 32 chars)
	Price          float64 `json:"price,omitempty"`         // Required for limit orders, optional for market
	TimeInForce    string  `json:"time_in_force,omitempty"` // Optional: "good_til_cancelled", "fill_or_kill", "immediate_or_cancel"
	MaxShow        float64 `json:"max_show,omitempty"`      // Optional: max amount to show on order book (for iceberg orders)
	PostOnly       bool    `json:"post_only,omitempty"`     // Optional: if true, order will only be posted to order book and never execute
	ReduceOnly     bool    `json:"reduce_only,omitempty"`   // Optional: if true, order will only reduce position
	StopPrice      float64 `json:"stop_price,omitempty"`    // Required for stop orders
	Trigger        string  `json:"trigger,omitempty"`       // Optional for stop orders: "index_price", "mark_price", "last_price"
	Advanced       string  `json:"advanced,omitempty"`      // Optional: "usd" or "implv" (USD or implied volatility for options)
}

// OrderResponse represents the response from a buy/sell order.
type OrderResponse struct {
	Order struct {
		OrderID             string  `json:"order_id"`
		OrderState          string  `json:"order_state"` // "open", "filled", "rejected", "cancelled"
		InstrumentName      string  `json:"instrument_name"`
		Direction           string  `json:"direction"` // "buy" or "sell"
		Amount              float64 `json:"amount"`
		FilledAmount        float64 `json:"filled_amount"`
		Price               float64 `json:"price"`
		AveragePrice        float64 `json:"average_price"`
		OrderType           string  `json:"order_type"`
		TimeInForce         string  `json:"time_in_force"`
		PostOnly            bool    `json:"post_only"`
		ReduceOnly          bool    `json:"reduce_only"`
		CreationTimestamp   int64   `json:"creation_timestamp"`
		LastUpdateTimestamp int64   `json:"last_update_timestamp"`
	} `json:"order"`
	Trades []struct {
		TradeID        string  `json:"trade_id"`
		InstrumentName string  `json:"instrument_name"`
		Direction      string  `json:"direction"`
		Amount         float64 `json:"amount"`
		Price          float64 `json:"price"`
		Timestamp      int64   `json:"timestamp"`
		Fee            float64 `json:"fee"`
		FeeCurrency    string  `json:"fee_currency"`
	} `json:"trades"`
}

// Credentials holds Deribit API credentials.
type Credentials struct {
	ClientID     string
	ClientSecret string
}

// authResponse represents the response from auth/login.
type authResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int    `json:"expires_in"` // seconds
}

// DeribitGateway implements the exchange.Gateway interface for Deribit.
type DeribitGateway struct {
	conn        *wsconn.Conn
	ctx         context.Context
	creds       Credentials
	mu          sync.Mutex
	pending     map[int64]chan rpcResult // rpc id -> response waiter
	idCounter   atomic.Int64
	accessToken string
	tokenExpiry time.Time
}

// rpcResult holds both response data and error.
type rpcResult struct {
	Result json.RawMessage
	Error  error
}

// NewGateway creates a new DeribitGateway with authentication.
func NewGateway(ctx context.Context, testnet bool, creds Credentials) exchange.Gateway {
	url := wsURL
	if testnet {
		url = wsTestURL
	}

	g := &DeribitGateway{
		ctx:     ctx,
		creds:   creds,
		pending: make(map[int64]chan rpcResult),
	}

	g.conn = wsconn.New(ctx, wsconn.Options{
		URL:       url,
		Handler:   g.handleMessage,
		OnConnect: g.onConnect,
		Logger:    slog.Default(),
	})

	return g
}

// onConnect is called by wsconn each time the connection is (re)established.
// It authenticates with Deribit using client credentials.
func (g *DeribitGateway) onConnect(c *wsconn.Conn) error {
	slog.Info("deribit: authenticating")

	// Use client_credentials grant type for authentication
	timestamp := strconv.FormatInt(time.Now().UnixMilli(), 10)
	nonce := timestamp // Simple nonce, could be more sophisticated

	// Create signature: timestamp + "\n" + nonce + "\n" + ""
	signature := g.createSignature(timestamp, nonce, "")

	params := map[string]any{
		"grant_type": "client_signature",
		"client_id":  g.creds.ClientID,
		"timestamp":  timestamp,
		"signature":  signature,
		"nonce":      nonce,
		"data":       "",
	}

	result, err := g.callRPC("public/auth", params)
	if err != nil {
		return fmt.Errorf("authentication failed: %w", err)
	}

	var authResp authResponse
	if err := json.Unmarshal(result, &authResp); err != nil {
		return fmt.Errorf("failed to parse auth response: %w", err)
	}

	g.mu.Lock()
	g.accessToken = authResp.AccessToken
	g.tokenExpiry = time.Now().Add(time.Duration(authResp.ExpiresIn) * time.Second)
	g.mu.Unlock()

	slog.Info("deribit: authenticated successfully", "expires_in", authResp.ExpiresIn)

	// Start token refresh routine
	go g.refreshTokenLoop()

	return nil
}

// createSignature generates HMAC-SHA256 signature for Deribit authentication.
func (g *DeribitGateway) createSignature(timestamp, nonce, data string) string {
	// Message format: timestamp + "\n" + nonce + "\n" + data
	message := timestamp + "\n" + nonce + "\n" + data

	h := hmac.New(sha256.New, []byte(g.creds.ClientSecret))
	h.Write([]byte(message))

	return hex.EncodeToString(h.Sum(nil))
}

// refreshTokenLoop periodically refreshes the access token before it expires.
func (g *DeribitGateway) refreshTokenLoop() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			g.mu.Lock()
			needsRefresh := time.Until(g.tokenExpiry) < 10*time.Minute
			token := g.accessToken
			g.mu.Unlock()

			if needsRefresh && token != "" {
				if err := g.refreshToken(); err != nil {
					slog.Warn("deribit: failed to refresh token", "err", err)
				}
			}
		case <-g.ctx.Done():
			return
		}
	}
}

// refreshToken refreshes the access token using the refresh token.
func (g *DeribitGateway) refreshToken() error {
	// Re-authenticate using the same method
	return g.onConnect(g.conn)
}

// handleMessage processes incoming WebSocket messages.
func (g *DeribitGateway) handleMessage(raw []byte) {
	var resp rpcResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		slog.Warn("deribit: unmarshal error", "err", err)
		return
	}

	g.mu.Lock()
	ch, ok := g.pending[resp.ID]
	delete(g.pending, resp.ID)
	g.mu.Unlock()

	if ok {
		result := rpcResult{}
		if resp.Error != nil {
			result.Error = fmt.Errorf("rpc %d: %s", resp.Error.Code, resp.Error.Message)
		} else {
			// For responses, the result is in the response itself, not in Params
			result.Result = resp.Params
		}
		ch <- result
	}
}

// callRPC sends a JSON-RPC request and waits for the response.
func (g *DeribitGateway) callRPC(method string, params any) (json.RawMessage, error) {
	id := g.idCounter.Add(1)
	respCh := make(chan rpcResult, 1)

	g.mu.Lock()
	g.pending[id] = respCh
	g.mu.Unlock()

	msg, err := json.Marshal(rpcRequest{
		JsonRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  params,
	})
	if err != nil {
		g.mu.Lock()
		delete(g.pending, id)
		g.mu.Unlock()
		return nil, err
	}

	if err := g.conn.Send(msg); err != nil {
		g.mu.Lock()
		delete(g.pending, id)
		g.mu.Unlock()
		return nil, err
	}

	select {
	case result := <-respCh:
		return result.Result, result.Error
	case <-time.After(10 * time.Second):
		return nil, fmt.Errorf("rpc timeout: %s", method)
	case <-g.ctx.Done():
		return nil, g.ctx.Err()
	}
}

// PlaceOrder implements the exchange.OrderPlacer interface.
func (g *DeribitGateway) PlaceOrder(order *pb.Order) (pb.OrderStatus,error) {
	// This is a placeholder to satisfy the interface
	// Use Buy() or Sell() methods with OrderParams instead
	slog.Warn("deribit: PlaceOrder() called without parameters - use Buy() or Sell() instead")

	endpoint := "private/buy"
	if order.Side == pb.Side_SELL {
		endpoint = "private/sell"
	}
	orderParams := OrderParams{
		InstrumentName: order.Symbol,
		Amount:         order.Quantity,
		// Type:           "limit", // Default to limit, could be enhanced to support other types
		// Price:          order.Price,
	}

	switch order.Type {
	case pb.OrderType_LIMIT:
		orderParams.Type = "limit"
		orderParams.Price = order.Price
	case pb.OrderType_MARKET:
		orderParams.Type = "market"
	default:
		slog.Warn("deribit: unsupported order type", "type", order.Type)
	}

	result, err := g.callRPC(endpoint, orderParams)
	if err != nil {
		slog.Warn("deribit: order placement failed", "err", err)
		return pb.OrderStatus_REJECTED, err
	}
	var resp OrderResponse
	if err := json.Unmarshal(result, &resp); err != nil {
		return pb.OrderStatus_REJECTED, fmt.Errorf("failed to parse order response: %w", err)
	}
	orderStatus := pb.OrderStatus_PENDING
	switch resp.Order.OrderState {
	case "open":
		orderStatus = pb.OrderStatus_PENDING
	case "filled":
		orderStatus = pb.OrderStatus_FILLED
	case "rejected":
		orderStatus = pb.OrderStatus_REJECTED
	case "cancelled":
		orderStatus = pb.OrderStatus_CANCELLED
	default:
		slog.Warn("deribit: unknown order state", "state", resp.Order.OrderState)
	}
	return orderStatus, nil
}
