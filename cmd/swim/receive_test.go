package main

import (
	"context"
	"net"
	"swim/internal/swim"
	"sync"
	"testing"
	"time"
)

// A packet connection without OS sockets, for testing receiver ownership/shutdown.
type testConn struct {
	packets chan []byte
	closed  chan struct{}
	once    sync.Once
}

func (c *testConn) ReadFrom(buffer []byte) (int, net.Addr, error) {
	select {
	case data := <-c.packets:
		return copy(buffer, data), &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9002}, nil
	case <-c.closed:
		return 0, nil, net.ErrClosed
	}
}
func (c *testConn) Close() error                          { c.once.Do(func() { close(c.closed) }); return nil }
func (c *testConn) LocalAddr() net.Addr                   { return &net.UDPAddr{} }
func (c *testConn) WriteTo([]byte, net.Addr) (int, error) { return 0, net.ErrClosed }
func (c *testConn) SetDeadline(time.Time) error           { return nil }
func (c *testConn) SetReadDeadline(time.Time) error       { return nil }
func (c *testConn) SetWriteDeadline(time.Time) error      { return nil }

func TestReceiverIgnoresMalformedPacketsAndOwnsBuffer(t *testing.T) {
	c := &testConn{packets: make(chan []byte, 3), closed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	messages := make(chan swim.ReceivedMessage, 2)
	errors := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		receive(ctx, c, messages, errors, func(string, ...any) {})
	}()
	defer func() { cancel(); c.Close(); <-done }()
	c.packets <- []byte("not JSON")
	c.packets <- []byte(`{"Type":"ping","From":"node-b","Seq":1}`)
	c.packets <- []byte(`{"Type":"ack","From":"node-c","Seq":2}`)
	var received []swim.ReceivedMessage
	for len(received) < 2 {
		select {
		case msg := <-messages:
			received = append(received, msg)
		case err := <-errors:
			t.Fatal(err)
		case <-time.After(time.Second):
			t.Fatal("receiver stopped after malformed packet")
		}
	}
	if received[0].Message.From != "node-b" || received[0].Message.Seq != 1 || received[1].Message.From != "node-c" {
		t.Fatalf("decoded messages changed when buffer was reused: %+v", received)
	}
}

func TestReceiverShutdownWithoutMessageConsumer(t *testing.T) {
	c := &testConn{packets: make(chan []byte, 1), closed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		receive(ctx, c, make(chan swim.ReceivedMessage), make(chan error, 1), func(string, ...any) {})
	}()
	c.packets <- []byte(`{"Type":"ping","From":"node-b","Seq":1}`)
	cancel()
	c.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("receiver leaked when channel had no consumer")
	}
}
