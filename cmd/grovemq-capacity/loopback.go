package main

import (
	"context"
	"net"
	"time"

	"github.com/turtacn/grovemq/pkg/broker"
)

// This mode exercises the actual broker listener and session actors on
// ephemeral loopback TCP. Only the CLI uses it, without external services.
func loopback(ctx context.Context) (string, func() int, func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, nil, err
	}
	b := broker.New("capacity", nil)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = b.ServeMQTT(ctx, ln) }()
	stop := func() {
		deadline := time.Now().Add(10 * time.Second)
		for b.ConnectionCount() > 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done
		_ = b.Close()
	}
	return ln.Addr().String(), b.ConnectionCount, stop, nil
}
