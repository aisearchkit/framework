//go:build linux

package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"runtime/trace"
	"strconv"
	"time"

	"github.com/aisearchkit/framework/httpx/transport/internal/epoll"
	"github.com/valyala/fasthttp"
)

// defaultReactorWorkers uses four workers when at least two Ps are available.
// The paired 4,096-connection acceptance workload showed that two workers
// leave throughput on the table; four workers improve request and upload
// throughput without the scheduler contention seen with larger pools.
func defaultReactorWorkers(procs int) int {
	if procs < 2 {
		return 1
	}
	return 4
}

func (r *Reactor) serveNative(server *fasthttp.Server, listener net.Listener) (bool, error) {
	if requiresStandardTransport(server) {
		return false, nil
	}
	if fmt.Sprintf("%T", listener) == "*tls.listener" {
		return false, nil
	}
	maxBody := server.MaxRequestBodySize
	if maxBody <= 0 {
		maxBody = fasthttp.DefaultMaxRequestBodySize
	}
	workers := defaultReactorWorkers(runtime.GOMAXPROCS(0))
	if configured := os.Getenv("FRAMEWORK_EPOLL_WORKERS"); configured != "" {
		if value, parseErr := strconv.Atoi(configured); parseErr == nil && value > 0 && value <= 4096 {
			workers = value
		}
	}
	loop, err := epoll.New(workers)
	if err != nil {
		return true, err
	}
	r.mu.Lock()
	if r.ipCounts == nil {
		r.ipCounts = make(map[string]int)
	}
	r.mu.Unlock()
	r.mu.Lock()
	r.nativeLoop = loop
	r.fallback = false
	r.mu.Unlock()
	err = loop.ServeWithHandlers(listener, func(c *epoll.Conn) error {
		return r.serveEpollAccept(server, epollReactorConn{Conn: c})
	}, func(c *epoll.Conn) bool {
		return r.readyEpollRequest(server, maxBody, epollReactorConn{Conn: c})
	}, func(c *epoll.Conn) error {
		requestErr := r.serveEpollRequest(server, maxBody, epollReactorConn{Conn: c})
		if errors.Is(requestErr, errReactorWouldBlock) {
			return epoll.ErrWouldBlock
		}
		if errors.Is(requestErr, errReactorYield) {
			return epoll.ErrYield
		}
		return requestErr
	})
	r.mu.Lock()
	if r.nativeLoop == loop {
		r.nativeLoop = nil
	}
	r.mu.Unlock()
	return true, err
}

func (r *Reactor) serveEpollAccept(server *fasthttp.Server, conn reactorEventConn) error {
	state := &reactorConnState{Context: context.Background(), headerEnd: -1}
	maxConns := server.Concurrency
	if maxConns <= 0 {
		maxConns = fasthttp.DefaultConcurrency
	}
	if r.active.Add(1) > int64(maxConns) {
		r.active.Add(-1)
		state.rejected = true
		conn.SetContext(state)
		_ = writeHTTPError(conn, fasthttp.StatusServiceUnavailable, "Service Unavailable")
		return nil
	}
	state.counted = true
	state.ip = connectionIP(conn.RemoteAddr())
	if server.MaxConnsPerIP > 0 {
		r.ipMu.Lock()
		r.ipCounts[state.ip]++
		count := r.ipCounts[state.ip]
		r.ipMu.Unlock()
		if count > server.MaxConnsPerIP {
			r.releaseConnection(state)
			state.rejected = true
			conn.SetContext(state)
			_ = writeHTTPError(conn, fasthttp.StatusTooManyRequests, "Too Many Requests")
			return nil
		}
	}
	if server.ReadTimeout > 0 {
		state.armTimeout(conn, server.ReadTimeout, timeoutRead)
	}
	conn.SetContext(state)
	conn.SetCloseCallback(func() {
		state.stopTimeout()
		if pending := state.takeHeaderContext(); pending != nil {
			r.releaseRequestContext(server, pending)
		}
		r.releaseConnection(state)
	})
	return nil
}

var errReactorWouldBlock = errors.New("transport: request needs more input")
var errReactorYield = errors.New("transport: yield owner turn")

const reactorMaxRequestsPerOwnerTurn = 8

// readyEpollRequest peeks at the owner ring while a frame is incomplete and
// detaches bytes only after the complete request is available. The same ring
// storage therefore receives every fragment without per-event accumulation
// copies.
func (r *Reactor) readyEpollRequest(server *fasthttp.Server, maxBody int, conn reactorEventConn) bool {
	phase := startTraceRegion("reactor.dispatcher.frame-readiness")
	defer endTraceRegion(phase)
	state, _ := conn.Context().(*reactorConnState)
	if state == nil || state.rejected {
		return false
	}
	state.readyFrame = 0
	state.readyHeaderEnd = -1
	// Keep incomplete request bytes in the socket ring. Peek is zero-copy;
	// TakeBuffered is reserved for a complete frame, so fragmented bodies are
	// appended by the next read syscall into the same backing allocation.
	buffered := conn.PeekBuffered()
	data := buffered
	if len(state.pending) > 0 {
		data = append(state.pending, buffered...)
	}
	if len(data) == 0 {
		return false
	}
	if r.statsEnabled {
		r.frameReadyCalls.Add(1)
		r.frameReadyBytes.Add(uint64(len(data)))
	}
	var frame, headerEnd int
	var complete bool
	var frameErr error
	if state.expectedFrame > 0 {
		frame, headerEnd = state.expectedFrame, state.expectedHeaderEnd
		complete = len(data) >= frame
	} else {
		headerEnd = bytes.Index(data, []byte("\r\n\r\n"))
		if headerEnd < 0 {
			if len(data) > nativeMaxHeaderBytes {
				frameErr = &requestLimitError{fasthttp.StatusRequestHeaderFieldsTooLarge, "Request Header Fields Too Large"}
			} else {
				return false
			}
		} else if headerEnd+4 > nativeMaxHeaderBytes {
			frameErr = &requestLimitError{fasthttp.StatusRequestHeaderFieldsTooLarge, "Request Header Fields Too Large"}
		} else {
			// Parse the HTTP header once with fasthttp. Retain the parsed header
			// while the body arrives, then hand the complete frame to the worker.
			ctx := r.acquireRequestContext(server, conn)
			state.input.Reset(data[:headerEnd+4])
			headerReader := acquireNativeReader(&state.input)
			headerErr := ctx.Request.Header.Read(headerReader)
			releaseNativeReader(headerReader)
			state.input.Reset(nil)
			if headerErr != nil {
				r.releaseRequestContext(server, ctx)
				_ = writeBadRequest(conn)
				return false
			}
			frame, complete, headerEnd, frameErr = requestFrameLengthFromHeader(data, maxBody, headerEnd, &ctx.Request.Header)
			if frameErr == nil {
				state.storeHeaderContext(ctx)
				state.expectedFrame = frame
				state.expectedHeaderEnd = headerEnd
			} else {
				r.releaseRequestContext(server, ctx)
			}
		}
	}
	if headerEnd >= 0 {
		state.headerEnd = headerEnd
		state.headerScan = headerEnd + 4
	}
	if frameErr != nil {
		status, message := fasthttp.StatusBadRequest, "Bad Request"
		var limitErr *requestLimitError
		if errors.As(frameErr, &limitErr) {
			status, message = limitErr.status, limitErr.message
		}
		_ = writeHTTPError(conn, status, message)
		return false
	}
	if !complete && frame > len(data) && frame <= 1<<20 {
		// Reserve a known Content-Length frame in the live ring. The next
		// EPOLLET read appends directly to this storage instead of copying each
		// fragment from a detached buffer into state.pending.
		if grower, ok := conn.(interface{ GrowInput(int) }); ok {
			grower.GrowInput(frame)
			if len(state.pending) == 0 {
				data = conn.PeekBuffered()
			}
		}
	}
	if trace.IsEnabled() && headerEnd >= 0 && state.traceTask == nil {
		state.traceCtx, state.traceTask = trace.NewTask(context.Background(), "reactor.request")
		trace.Log(state.traceCtx, "epoll.queue", "frame-header-complete")
		if traced, ok := conn.(interface{ SetTraceContext(context.Context) }); ok {
			traced.SetTraceContext(state.traceCtx)
		}
	}
	if !complete {
		if conn.ReadError() != nil {
			return false
		}
		if headerEnd >= 0 && !state.expectContinue {
			headerBytes := data[:headerEnd+4]
			bodyArrived := len(data) > len(headerBytes)
			if parsed := state.peekHeaderContext(); parsed != nil {
				if err := maybeSendContinueParsed(conn, headerBytes, bodyArrived, &parsed.Request.Header); err != nil {
					_ = conn.Close()
					return false
				}
			} else if err := maybeSendContinue(conn, headerBytes, bodyArrived); err != nil {
				_ = conn.Close()
				return false
			}
			state.expectContinue = true
		}
		return false
	}
	// Only a complete frame is detached from the socket ring. If the request
	// was pipelined, TakeBuffered also transfers the following bytes for the
	// same serialized request turn.
	if len(state.pending) == 0 {
		state.pending = conn.TakeBuffered()
	} else {
		state.pending = append(state.pending, conn.TakeBuffered()...)
	}
	if state.pendingBase == nil {
		state.pendingBase = state.pending
	}

	state.readyFrame = frame
	state.readyHeaderEnd = headerEnd
	if frame > headerEnd+4 {
		if setter, ok := conn.(interface{ SetWorkerDirectWrite(bool) }); ok {
			setter.SetWorkerDirectWrite(os.Getenv("FRAMEWORK_EPOLL_WORKER_WRITE_BODY") == "1" || (os.Getenv("FRAMEWORK_EPOLL_WORKER_WRITE_BODY") == "" && runtime.GOMAXPROCS(0) >= 11))
		}
	}
	if state.traceTask != nil {
		trace.Log(state.traceCtx, "epoll.queue", "frame-complete")
		trace.Log(state.traceCtx, "dispatcher-worker", "enqueued")
	}
	return true
}

func (r *Reactor) restorePendingInput(conn reactorEventConn, state *reactorConnState, required int) {
	if len(state.pending) == 0 {
		return
	}
	restorer, ok := conn.(interface{ RestoreBufferedInput([]byte, int) bool })
	if !ok || !restorer.RestoreBufferedInput(state.pending, required) {
		return
	}
	state.pending = nil
	state.pendingBase = nil
}

// serveEpollRequest processes a complete request frame identified by the
// owning event loop. Shared-dispatcher mode runs it on a bounded worker;
// worker-poller mode runs it inline on the connection owner. It depends only
// on reactorEventConn, not on the concrete epoll.Conn implementation.
func (r *Reactor) serveEpollRequest(server *fasthttp.Server, maxBody int, conn reactorEventConn) error {
	state, _ := conn.Context().(*reactorConnState)
	if state != nil && state.rejected {
		return errReactorWouldBlock
	}
	if state == nil {
		return errors.New("transport: missing accepted-connection state")
	}
	if state.pendingBase == nil && len(state.pending) > 0 {
		state.pendingBase = state.pending
	}
	if state.traceTask != nil {
		trace.Log(state.traceCtx, "dispatcher-worker", "started")
		defer func() {
			if traced, ok := conn.(interface{ SetTraceContext(context.Context) }); ok {
				traced.SetTraceContext(nil)
			}
			state.traceTask.End()
			state.traceTask = nil
			state.traceCtx = nil
		}()
	}

	// readyEpollRequest has already detached the complete frame and any
	// pipelined bytes from the owner ring. This request turn exclusively owns
	// state.pending until it yields for more input.
	requestsProcessed := 0
	yieldEnabled := false
	if owner, ok := conn.(interface{ OwnerTurnYieldEnabled() bool }); ok {
		yieldEnabled = owner.OwnerTurnYieldEnabled()
	}
	for len(state.pending) > 0 {
		frame, complete, headerEnd, frameErr := state.readyFrame, state.readyFrame > 0, state.readyHeaderEnd, error(nil)
		state.readyFrame = 0
		state.readyHeaderEnd = -1
		if !complete {
			frameRegion := startTraceRegion("reactor.request.frame-validation")
			frame, complete, headerEnd, frameErr = requestFrameLength(state.pending, maxBody)
			endTraceRegion(frameRegion)
		}
		if headerEnd >= 0 {
			state.headerEnd = headerEnd
			state.headerScan = headerEnd + 4
		}
		if frame > 0 && headerEnd >= 0 && frame <= 256<<10 &&
			len(state.pending) >= headerEnd+4+(4<<10) && cap(state.pending) < frame {
			required := frame
			if len(state.pending) > required {
				required = len(state.pending)
			}
			r.ensureRequestBuffer(conn, state, required)
		}
		if frameErr != nil {
			status, message := fasthttp.StatusBadRequest, "Bad Request"
			var limitErr *requestLimitError
			if errors.As(frameErr, &limitErr) {
				status, message = limitErr.status, limitErr.message
			}
			if err := writeHTTPError(conn, status, message); err != nil {
				return err
			}
			return errReactorWouldBlock
		}
		if !complete {
			if conn.ReadError() != nil {
				return errors.New("transport: incomplete request at peer EOF")
			}
			if headerEnd := bytes.Index(state.pending, []byte("\r\n\r\n")); headerEnd >= 0 && !state.expectContinue {
				headerBytes := state.pending[:headerEnd+4]
				bodyArrived := len(state.pending) > len(headerBytes)
				if err := maybeSendContinue(conn, headerBytes, bodyArrived); err != nil {
					return err
				}
				state.expectContinue = true
			}
			r.restorePendingInput(conn, state, frame)
			return errReactorWouldBlock
		}
		if r.statsEnabled {
			r.requestFrames.Add(1)
			r.requestFrameBytes.Add(uint64(frame))
		}
		// Keep the pipelined tail as a view into the owning buffer. processBytes
		// is restricted to the current frame, so it cannot mutate the tail. The
		// owning allocation is recycled only after every buffered frame is done.
		pipeline := state.pending[frame:]
		state.pending = state.pending[:frame]
		processErr := r.processBytes(server, maxBody, conn, state)
		if processErr != nil {
			return processErr
		}
		state.pending = pipeline
		requestsProcessed++
		if len(state.pending) == 0 {
			break
		}
		if yieldEnabled && requestsProcessed >= reactorMaxRequestsPerOwnerTurn {
			return errReactorYield
		}
	}
	if conn.ReadError() != nil {
		return conn.Close()
	}
	if len(state.pending) == 0 && cap(state.pendingBase) > 0 {
		conn.RecycleBuffer(state.pendingBase)
		state.pendingBase = nil
	}
	if len(state.pending) == 0 && cap(state.pending) > 0 {
		if reuser, ok := conn.(interface{ ReuseInputBuffer([]byte) bool }); ok && reuser.ReuseInputBuffer(state.pending) {
			state.pending = nil
		} else if cap(state.pending) > 128<<10 {
			conn.RecycleBuffer(state.pending)
			state.pending = nil
		}
	}
	return errReactorWouldBlock
}

// requestFrameLength returns the first complete HTTP/1 request frame. Chunked
// bodies are scanned without decoding; fasthttp remains responsible for parsing.
type requestLimitError struct {
	status  int
	message string
}

func (e *requestLimitError) Error() string { return e.message }

func requestFramingHeaders(header []byte) (contentLength int64, chunked bool, err error) {
	contentLength = -2 // fasthttp's no-body sentinel
	transferEncodingSeen := false
	lineEnd := bytes.Index(header, []byte("\r\n"))
	if lineEnd < 0 {
		return 0, false, fmt.Errorf("invalid request line")
	}
	for pos := lineEnd + 2; pos < len(header); {
		rel := bytes.Index(header[pos:], []byte("\r\n"))
		if rel < 0 {
			return 0, false, fmt.Errorf("invalid header line")
		}
		if rel == 0 {
			break
		}
		line := header[pos : pos+rel]
		colon := bytes.IndexByte(line, ':')
		if colon <= 0 {
			return 0, false, fmt.Errorf("invalid header field")
		}
		key := line[:colon]
		value := bytes.Trim(line[colon+1:], " \t")
		if bytes.EqualFold(key, []byte("Content-Length")) {
			if contentLength != -2 {
				return 0, false, fmt.Errorf("duplicate Content-Length")
			}
			v, ok := parseDecimalBytes(value)
			if !ok {
				return 0, false, fmt.Errorf("invalid Content-Length")
			}
			contentLength = v
		} else if bytes.EqualFold(key, []byte("Transfer-Encoding")) {
			if transferEncodingSeen || !bytes.EqualFold(value, []byte("chunked")) {
				return 0, false, fmt.Errorf("unsupported or duplicate Transfer-Encoding")
			}
			transferEncodingSeen = true
			chunked = true
		}
		pos += rel + 2
	}
	if chunked && contentLength >= 0 {
		return 0, false, fmt.Errorf("both Transfer-Encoding and Content-Length are present")
	}
	if chunked {
		contentLength = -1
	}
	return contentLength, chunked, nil
}

func parseDecimalBytes(v []byte) (int64, bool) {
	if len(v) == 0 {
		return 0, false
	}
	var n int64
	for _, c := range v {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := int64(c - '0')
		if n > (1<<63-1-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	return n, true
}

func parseHexBytes(v []byte) (uint64, bool) {
	if len(v) == 0 {
		return 0, false
	}
	var n uint64
	for _, c := range v {
		var d byte
		switch {
		case c >= '0' && c <= '9':
			d = c - '0'
		case c >= 'a' && c <= 'f':
			d = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			d = c - 'A' + 10
		default:
			return 0, false
		}
		if n > (^uint64(0)-uint64(d))/16 {
			return 0, false
		}
		n = n*16 + uint64(d)
	}
	return n, true
}

func requestFrameLengthFromHeader(data []byte, maxBody, headerEnd int, header *fasthttp.RequestHeader) (frame int, complete bool, parsedHeaderEnd int, err error) {
	contentLength := header.ContentLength()
	return requestFrameLengthFromFraming(data, maxBody, headerEnd, int64(contentLength), contentLength == -1)
}

func requestFrameLength(data []byte, maxBody int) (frame int, complete bool, headerEnd int, err error) {
	headerEnd = bytes.Index(data, []byte("\r\n\r\n"))
	if headerEnd < 0 {
		if len(data) > nativeMaxHeaderBytes {
			return 0, false, -1, &requestLimitError{fasthttp.StatusRequestHeaderFieldsTooLarge, "Request Header Fields Too Large"}
		}
		return 0, false, -1, nil
	}
	if headerEnd+4 > nativeMaxHeaderBytes {
		return 0, false, headerEnd, &requestLimitError{fasthttp.StatusRequestHeaderFieldsTooLarge, "Request Header Fields Too Large"}
	}
	contentLength, chunked, headerErr := requestFramingHeaders(data[:headerEnd+2])
	if headerErr != nil {
		return 0, false, headerEnd, headerErr
	}
	return requestFrameLengthFromFraming(data, maxBody, headerEnd, contentLength, chunked)
}

func requestFrameLengthFromFraming(data []byte, maxBody, headerEnd int, contentLength int64, chunked bool) (frame int, complete bool, parsedHeaderEnd int, err error) {
	bodyStart := headerEnd + 4
	if contentLength >= 0 {
		if contentLength > int64(maxBody) {
			return 0, false, headerEnd, &requestLimitError{fasthttp.StatusRequestEntityTooLarge, "Payload Too Large"}
		}
		end := bodyStart + int(contentLength)
		return end, len(data) >= end, headerEnd, nil
	}
	if !chunked {
		return bodyStart, len(data) >= bodyStart, headerEnd, nil
	}
	// Chunked transfer coding: each size line, data, CRLF, then trailers.
	pos := bodyStart
	var totalBody uint64
	for {
		lineEnd := bytes.Index(data[pos:], []byte("\r\n"))
		if lineEnd < 0 {
			return 0, false, headerEnd, nil
		}
		line := data[pos : pos+lineEnd]
		if semi := bytes.IndexByte(line, ';'); semi >= 0 {
			line = line[:semi]
		}
		size, ok := parseHexBytes(bytes.TrimSpace(line))
		if !ok {
			return 0, false, headerEnd, fmt.Errorf("invalid chunk size")
		}
		pos += lineEnd + 2
		if size == 0 {
			trailerEnd := bytes.Index(data[pos:], []byte("\r\n\r\n"))
			if len(data) >= pos+2 && bytes.HasPrefix(data[pos:], []byte("\r\n")) {
				return pos + 2, true, headerEnd, nil
			}
			if trailerEnd < 0 {
				return 0, false, headerEnd, nil
			}
			return pos + trailerEnd + 4, true, headerEnd, nil
		}
		totalBody += size
		if totalBody > uint64(maxBody) {
			return 0, false, headerEnd, &requestLimitError{fasthttp.StatusRequestEntityTooLarge, "Payload Too Large"}
		}
		if pos+int(size)+2 > len(data) {
			return 0, false, headerEnd, nil
		}
		pos += int(size)
		if !bytes.HasPrefix(data[pos:], []byte("\r\n")) {
			if len(data) < pos+2 {
				return 0, false, headerEnd, nil
			}
			return 0, false, headerEnd, fmt.Errorf("invalid chunk terminator")
		}
		pos += 2
	}

}

type epollReactorConn struct{ *epoll.Conn }

func (c epollReactorConn) Close() error                     { return c.Conn.CloseAfterWrite() }
func (c epollReactorConn) Writer() reactorConnWriter        { return epollReactorWriter{Conn: c.Conn} }
func (c epollReactorConn) WriteOwned(p []byte) (int, error) { return c.Conn.WriteOwned(p) }
func (c epollReactorConn) TakeBuffered() []byte             { return c.Conn.TakeBuffered() }
func (c epollReactorConn) RestoreBufferedInput(p []byte, required int) bool {
	return c.Conn.RestoreBufferedInput(p, required)
}
func (c epollReactorConn) PeekBuffered() []byte   { return c.Conn.PeekBuffered() }
func (c epollReactorConn) GrowInput(required int) { c.Conn.GrowInput(required) }
func (c epollReactorConn) ReuseInputBuffer(buf []byte) bool {
	return c.Conn.ReuseInputBuffer(buf)
}
func (c epollReactorConn) SetWorkerDirectWrite(enabled bool) { c.Conn.SetWorkerDirectWrite(enabled) }
func (c epollReactorConn) RecycleBuffer(p []byte)            { c.Conn.RecycleBuffer(p) }
func (c epollReactorConn) AcquireBuffer(n int) []byte        { return c.Conn.AcquireBuffer(n) }
func (c epollReactorConn) ReadError() error                  { return c.Conn.ReadError() }
func (c epollReactorConn) ReadDeadlineActive() bool          { return c.Conn.ReadDeadlineActive() }
func (c epollReactorConn) WriteDeadlineActive() bool         { return c.Conn.WriteDeadlineActive() }
func (c epollReactorConn) Context() any                      { return c.Conn.Context() }
func (c epollReactorConn) SetContext(v any)                  { c.Conn.SetContext(v) }
func (c epollReactorConn) SetCloseCallback(fn func())        { c.Conn.SetCloseCallback(fn) }
func (c epollReactorConn) SetReadTimeout(d time.Duration) error {
	if d <= 0 {
		return c.SetReadDeadline(time.Time{})
	}
	return c.SetReadDeadline(time.Now().Add(d))
}
func (c epollReactorConn) SetWriteTimeout(d time.Duration) error {
	if d <= 0 {
		return c.SetWriteDeadline(time.Time{})
	}
	return c.SetWriteDeadline(time.Now().Add(d))
}

type epollReactorWriter struct{ Conn *epoll.Conn }

func (w epollReactorWriter) WriteBinary(p []byte) (int, error) { return w.Conn.Write(p) }
func (w epollReactorWriter) Flush() error                      { w.Conn.MarkTxFlush(); return nil }

var _ reactorEventConn = epollReactorConn{}
