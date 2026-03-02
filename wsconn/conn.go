// Package wsconn provides a managed WebSocket connection with automatic
// reconnection, a serialised write loop, and a pluggable message handler.
// Exchange clients embed or compose this to get connection management for free.
package wsconn

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	defaultWriteTimeout   = 5 * time.Second
	defaultReconnectDelay = 2 * time.Second
	defaultPingInterval   = 15 * time.Second
	sendBuffer            = 64
)

// Handler is called for every inbound message. Implementations must be
// goroutine-safe — they are called from the read loop.
type Handler func(msg []byte)

// Options configures the connection.
type Options struct {
	// URL is the WebSocket endpoint to connect to.
	URL string

	// Handler is called for every inbound message.
	Handler Handler

	// OnConnect is called each time a connection is established (including
	// reconnects). Use it to re-send subscriptions or authenticate.
	// Returning an error closes the connection and triggers a reconnect.
	OnConnect func(c *Conn) error

	// Logger is used for internal events. Defaults to slog.Default().
	Logger *slog.Logger

	WriteTimeout   time.Duration
	ReconnectDelay time.Duration
	PingInterval   time.Duration
}

func (o *Options) withDefaults() *Options {
	out := *o
	if out.WriteTimeout == 0 {
		out.WriteTimeout = defaultWriteTimeout
	}
	if out.ReconnectDelay == 0 {
		out.ReconnectDelay = defaultReconnectDelay
	}
	if out.PingInterval == 0 {
		out.PingInterval = defaultPingInterval
	}
	if out.Logger == nil {
		out.Logger = slog.Default()
	}
	return &out
}

// Conn is a managed WebSocket connection.
type Conn struct {
	opts   *Options
	send   chan []byte
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New creates a Conn and starts connecting in the background.
// The connection is not yet established when New returns.
func New(ctx context.Context, opts Options) *Conn {
	ctx, cancel := context.WithCancel(ctx)
	c := &Conn{
		opts:   opts.withDefaults(),
		send:   make(chan []byte, sendBuffer),
		ctx:    ctx,
		cancel: cancel,
	}
	c.wg.Add(1)
	go c.runLoop()
	return c
}

// Send enqueues a message to be written to the WebSocket.
// Returns an error if the context is cancelled or the send buffer is full.
func (c *Conn) Send(msg []byte) error {
	select {
	case c.send <- msg:
		return nil
	case <-c.ctx.Done():
		return fmt.Errorf("wsconn: connection closed")
	default:
		return fmt.Errorf("wsconn: send buffer full")
	}
}

// Close shuts down the connection gracefully.
func (c *Conn) Close() error {
	c.cancel()
	c.wg.Wait()
	return nil
}

// --- internal ---

func (c *Conn) runLoop() {
	defer c.wg.Done()
	for {
		if err := c.connect(); err != nil {
			c.opts.Logger.Warn("wsconn: connection error", "err", err)
		}
		select {
		case <-c.ctx.Done():
			return
		case <-time.After(c.opts.ReconnectDelay):
			c.opts.Logger.Info("wsconn: reconnecting", "url", c.opts.URL)
		}
	}
}

func (c *Conn) connect() error {
	conn, _, err := websocket.DefaultDialer.DialContext(c.ctx, c.opts.URL, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	c.opts.Logger.Info("wsconn: connected", "url", c.opts.URL)
	defer conn.Close()

	// inner context so goroutines below exit when this connection drops
	connCtx, connCancel := context.WithCancel(c.ctx)
	defer connCancel()

	readErr := make(chan error, 1)

	// read loop — must start before OnConnect so responses can be received
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		readErr <- c.readLoop(conn, connCtx)
	}()

	// write loop
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.writeLoop(conn, connCtx, connCancel)
	}()

	// ping loop
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.pingLoop(conn, connCtx)
	}()

	// call OnConnect hook (re-auth, re-subscribe, etc.)
	if c.opts.OnConnect != nil {
		if err := c.opts.OnConnect(c); err != nil {
			connCancel()
			return fmt.Errorf("on-connect hook: %w", err)
		}
	}

	return <-readErr
}

func (c *Conn) readLoop(conn *websocket.Conn, ctx context.Context) error {
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil // clean shutdown
			}
			return fmt.Errorf("read: %w", err)
		}
		if c.opts.Handler != nil {
			c.opts.Handler(msg)
		}
	}
}

func (c *Conn) writeLoop(conn *websocket.Conn, ctx context.Context, cancel context.CancelFunc) {
	for {
		select {
		case msg := <-c.send:
			conn.SetWriteDeadline(time.Now().Add(c.opts.WriteTimeout))
			if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				c.opts.Logger.Warn("wsconn: write error", "err", err)
				cancel() // signal the read loop to exit, triggering reconnect
				return
			}
		case <-ctx.Done():
			// send a clean close frame before exiting
			conn.WriteControl(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
				time.Now().Add(c.opts.WriteTimeout),
			)
			return
		}
	}
}

func (c *Conn) pingLoop(conn *websocket.Conn, ctx context.Context) {
	t := time.NewTicker(c.opts.PingInterval)
	defer t.Stop()
	conn.SetPongHandler(func(string) error {
		// reset read deadline on pong — keeps connection alive
		conn.SetReadDeadline(time.Now().Add(c.opts.PingInterval * 2))
		return nil
	})
	for {
		select {
		case <-t.C:
			conn.SetWriteDeadline(time.Now().Add(c.opts.WriteTimeout))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.opts.Logger.Warn("wsconn: ping error", "err", err)
				return
			}
		case <-ctx.Done():
			return
		}
	}
}
