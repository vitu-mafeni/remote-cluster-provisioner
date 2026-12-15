package ssh

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"
)

// A host that accepts TCP but never speaks SSH must not hold the caller past
// its context.
func TestConnectCtxAbandonsStalledHandshake(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = c.Close() }() // hold open, never reply
		}
	}()
	_, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := ConnectCtx(ctx, "127.0.0.1", port, "u", "pw"); err == nil {
		t.Fatal("expected error from stalled handshake")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("ConnectCtx took %v; should return when ctx ends", d)
	}
}
