//go:build linux

package epoll

import (
	"bytes"
	"testing"
)

func TestByteRingWrapsWithoutCompacting(t *testing.T) {
	ring := newByteRing(make([]byte, 0, 8))
	copy(ring.writable(), "abcdef")
	ring.commitWrite(6)
	var prefix [5]byte
	if n := ring.readInto(prefix[:]); n != len(prefix) || string(prefix[:]) != "abcde" {
		t.Fatalf("read prefix = %q (%d), want abcde (5)", prefix[:], n)
	}
	copy(ring.writable(), "gh")
	ring.commitWrite(2)
	copy(ring.writable(), "ij")
	ring.commitWrite(2)
	if got := ring.take(); !bytes.Equal(got, []byte("fghij")) {
		t.Fatalf("wrapped take = %q, want fghij", got)
	}
}

func TestByteRingGrowsAndPreservesWrappedData(t *testing.T) {
	ring := newByteRing(make([]byte, 0, 4))
	copy(ring.writable(), "abcd")
	ring.commitWrite(4)
	copy(ring.writable(), "efgh")
	ring.commitWrite(4)
	got := make([]byte, 8)
	if n := ring.readInto(got); n != len(got) || string(got) != "abcdefgh" {
		t.Fatalf("read after grow = %q (%d), want abcdefgh (8)", got, n)
	}
}

func TestByteRingTakeTransfersContiguousStorage(t *testing.T) {
	ring := newByteRing(make([]byte, 0, 16))
	copy(ring.writable(), "request")
	ring.commitWrite(len("request"))
	got := ring.take()
	if string(got) != "request" {
		t.Fatalf("take = %q, want request", got)
	}
	if len(ring.data) != 0 || ring.size != 0 {
		t.Fatalf("ring retained transferred storage: %+v", ring)
	}
}

func TestByteRingStoragePoolSupportsTwoMiBFrames(t *testing.T) {
	storage := acquireByteRingStorage((1 << 20) + 1)
	if got, want := cap(storage), 2<<20; got != want {
		t.Fatalf("buffer capacity = %d, want %d", got, want)
	}
	releaseByteRingStorage(storage)

	reused := acquireByteRingStorage((1 << 20) + 1)
	if got, want := cap(reused), 2<<20; got != want {
		t.Fatalf("reused buffer capacity = %d, want %d", got, want)
	}
	releaseByteRingStorage(reused)
}

func TestByteRingUsesGrowthHintOnFirstExpansion(t *testing.T) {
	ring := newByteRing(make([]byte, 0, 4))
	ring.growthHint = 16 << 10
	copy(ring.writable(), "abcd")
	ring.commitWrite(4)
	_ = ring.writable()
	if got := cap(ring.data); got != 16<<10 {
		t.Fatalf("ring capacity after hinted growth = %d, want %d", got, 16<<10)
	}
}
