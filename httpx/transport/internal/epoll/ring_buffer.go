//go:build linux

package epoll

import "sync"

// byteRing is a connection-owned circular input buffer. It avoids compacting
// unread bytes after partial consumption; data is linearized only when a
// caller explicitly requests a contiguous view of wrapped input.
const maxPooledByteRingCapacity = 1 << 20

var byteRingStoragePools [9]sync.Pool

// acquireByteRingStorage reuses power-of-two buffers across connections. The
// 4 KiB..1 MiB classes cover normal request frames; larger frames remain
// allocatable but are deliberately not retained in the shared pool.
func acquireByteRingStorage(required int) []byte {
	capacity := defaultReadBuffer
	for capacity < required {
		capacity <<= 1
	}
	if capacity <= maxPooledByteRingCapacity {
		index := 0
		for size := defaultReadBuffer; size < capacity; size <<= 1 {
			index++
		}
		if pooled := byteRingStoragePools[index].Get(); pooled != nil {
			return pooled.([]byte)[:capacity]
		}
	}
	return make([]byte, capacity)
}

func releaseByteRingStorage(storage []byte) {
	capacity := cap(storage)
	if capacity < defaultReadBuffer || capacity > maxPooledByteRingCapacity {
		return
	}
	index := 0
	for size := defaultReadBuffer; size < capacity; size <<= 1 {
		index++
	}
	if defaultReadBuffer<<index != capacity {
		return
	}
	byteRingStoragePools[index].Put(storage[:capacity])
}

type byteRing struct {
	data        []byte
	read, write int
	size        int
}

func newByteRing(storage []byte) byteRing {
	if cap(storage) == 0 {
		return byteRing{}
	}
	return byteRing{data: storage[:cap(storage)]}
}

func (r *byteRing) writable() []byte {
	if len(r.data) == 0 {
		r.data = acquireByteRingStorage(defaultReadBuffer)
	}
	if r.size == len(r.data) {
		r.grow()
	}
	if r.write >= r.read {
		if r.write < len(r.data) {
			return r.data[r.write:]
		}
		if r.read > 0 {
			return r.data[:r.read]
		}
		r.grow()
		return r.data[r.write:]
	}
	return r.data[r.write:r.read]
}

func (r *byteRing) commitWrite(n int) {
	if n <= 0 {
		return
	}
	r.write = (r.write + n) % len(r.data)
	r.size += n
}

func (r *byteRing) growTo(required int) {
	if required <= len(r.data) {
		return
	}
	old := r.data
	capacity := len(old)
	if capacity < defaultReadBuffer {
		capacity = defaultReadBuffer
	}
	for capacity < required {
		capacity <<= 1
	}
	next := acquireByteRingStorage(capacity)
	if r.size > 0 {
		first := r.size
		if first > len(old)-r.read {
			first = len(old) - r.read
		}
		copy(next, old[r.read:r.read+first])
		copy(next[first:], old[:r.size-first])
	}
	r.data = next
	r.read = 0
	r.write = r.size
	releaseByteRingStorage(old)
}

func (r *byteRing) grow() {
	region := startTraceRegion("epoll.read-buffer.ring-grow")
	defer endTraceRegion(region)
	old := r.data
	capacity := len(old) * 2
	if capacity < defaultReadBuffer {
		capacity = defaultReadBuffer
	}
	next := acquireByteRingStorage(capacity)
	if r.size > 0 {
		first := r.size
		if first > len(old)-r.read {
			first = len(old) - r.read
		}
		copy(next, old[r.read:r.read+first])
		copy(next[first:], old[:r.size-first])
	}
	r.data = next
	r.read = 0
	r.write = r.size
	releaseByteRingStorage(old)
}

func (r *byteRing) consume(n int) {
	if n <= 0 {
		return
	}
	if n > r.size {
		n = r.size
	}
	r.read = (r.read + n) % len(r.data)
	r.size -= n
	if r.size == 0 {
		r.read, r.write = 0, 0
	}
}

func (r *byteRing) readInto(dst []byte) int {
	if len(dst) == 0 || r.size == 0 {
		return 0
	}
	n := r.size
	if n > len(dst) {
		n = len(dst)
	}
	first := n
	if first > len(r.data)-r.read {
		first = len(r.data) - r.read
	}
	copy(dst, r.data[r.read:r.read+first])
	if first < n {
		copy(dst[first:n], r.data[:n-first])
	}
	r.consume(n)
	return n
}

func (r *byteRing) appendTo(dst []byte) []byte {
	if r.size == 0 {
		return dst
	}
	first := r.size
	if first > len(r.data)-r.read {
		first = len(r.data) - r.read
	}
	dst = append(dst, r.data[r.read:r.read+first]...)
	if first < r.size {
		dst = append(dst, r.data[:r.size-first]...)
	}
	r.consume(r.size)
	return dst
}

// take transfers the backing storage when unread bytes are contiguous. If
// the ring wraps, it returns one compact copy and keeps its storage reusable.
// peek returns a contiguous view without consuming the buffered bytes. If
// the ring wraps, it linearizes once and keeps the resulting storage owned by
// the ring until TakeBuffered transfers it to the request worker.
func (r *byteRing) peek() []byte {
	if r.size == 0 {
		return nil
	}
	if r.read+r.size <= len(r.data) {
		return r.data[r.read : r.read+r.size]
	}
	old := r.data
	next := acquireByteRingStorage(r.size)
	first := r.size
	if first > len(old)-r.read {
		first = len(old) - r.read
	}
	copy(next, old[r.read:r.read+first])
	copy(next[first:], old[:r.size-first])
	r.data, r.read, r.write = next, 0, r.size
	releaseByteRingStorage(old)
	return r.data[:r.size]
}

func (r *byteRing) take() []byte {
	if r.size == 0 {
		return nil
	}
	if r.read+r.size <= len(r.data) {
		out := r.data[r.read : r.read+r.size]
		r.data = nil
		r.read, r.write, r.size = 0, 0, 0
		return out
	}
	region := startTraceRegion("epoll.read-buffer.ring-linearize")
	out := make([]byte, r.size)
	r.readInto(out)
	endTraceRegion(region)
	return out
}
