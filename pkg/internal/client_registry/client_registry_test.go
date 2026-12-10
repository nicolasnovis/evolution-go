package client_registry

import (
	"testing"
	"time"
)

func TestSendKillNilChannelReturnsImmediately(t *testing.T) {
	start := time.Now()
	if SendKill(nil, true, time.Second) {
		t.Fatal("send on nil channel reported as delivered")
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("send on nil channel waited for the timeout")
	}
}

func TestSendKillWithoutReceiverGivesUp(t *testing.T) {
	ch := make(chan bool)
	done := make(chan bool, 1)
	go func() { done <- SendKill(ch, false, 50*time.Millisecond) }()
	select {
	case sent := <-done:
		if sent {
			t.Fatal("no receiver, but send reported as delivered")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendKill blocked past its timeout")
	}
}

func TestSendKillDeliversValue(t *testing.T) {
	ch := make(chan bool)
	got := make(chan bool, 1)
	go func() { got <- <-ch }()
	if !SendKill(ch, true, time.Second) {
		t.Fatal("send not delivered to a waiting receiver")
	}
	if v := <-got; v != true {
		t.Fatalf("receiver got %v, want true", v)
	}
}

func TestSendKillClosedChannelDoesNotPanic(t *testing.T) {
	ch := make(chan bool)
	close(ch)
	if SendKill(ch, true, 50*time.Millisecond) {
		t.Fatal("send on closed channel reported as delivered")
	}
}
