package transport

import (
	"sync"
	"testing"

	"github.com/valyala/fasthttp"
)

func TestReactorCallbackStateDisconnectOrdering(t *testing.T) {
	server := &fasthttp.Server{}
	t.Run("disconnect after callback starts", func(t *testing.T) {
		state := &reactorConnState{}
		r := NewReactor()
		if !state.beginRequestCallback() {
			t.Fatal("callback unexpectedly rejected")
		}
		r.markDisconnected(server, state)
		if got := state.callbackState.Load(); got != reactorCallbackDisconnected+reactorCallbackActive {
			t.Fatalf("callback state before callback exit = %d, want %d", got, reactorCallbackDisconnected+reactorCallbackActive)
		}
		r.endRequestCallback(server, state)
		if got := state.callbackState.Load(); got != reactorCallbackDisconnected {
			t.Fatalf("callback state after callback exit = %d, want %d", got, reactorCallbackDisconnected)
		}
		if state.beginRequestCallback() {
			t.Fatal("callback started after disconnect")
		}
	})

	t.Run("disconnect before callback starts", func(t *testing.T) {
		state := &reactorConnState{}
		NewReactor().markDisconnected(server, state)
		if state.beginRequestCallback() {
			t.Fatal("callback started after disconnect")
		}
		if got := state.callbackState.Load(); got != reactorCallbackDisconnected {
			t.Fatalf("callback state = %d, want %d", got, reactorCallbackDisconnected)
		}
	})

	t.Run("concurrent disconnect and callback start", func(t *testing.T) {
		const iterations = 1000
		r := NewReactor()
		for i := 0; i < iterations; i++ {
			state := &reactorConnState{}
			started := make(chan struct{})
			finish := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				if state.beginRequestCallback() {
					close(started)
					<-finish
					r.endRequestCallback(server, state)
				} else {
					close(started)
				}
			}()
			r.markDisconnected(server, state)
			<-started
			close(finish)
			wg.Wait()
			if got := state.callbackState.Load(); got != reactorCallbackDisconnected {
				t.Fatalf("iteration %d: callback state = %d, want %d", i, got, reactorCallbackDisconnected)
			}
		}
	})
}
