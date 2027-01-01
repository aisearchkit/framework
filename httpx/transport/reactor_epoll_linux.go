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

func maxRequestFrameBufferSize(maxBody int) int {
	maxInt := int(^uint(0) >> 1)
	if maxBody > maxInt-nativeMaxHeaderBytes {
		return epoll.MaxPooledByteRingCapacity
	}
	maxFrame := maxBody + nativeMaxHeaderBytes
	if maxFrame > epoll.MaxPooledByteRingCapacity {
		return epoll.MaxPooledByteRingCapacity
	}
	return maxFrame
}

// defaultReactorWorkers keeps three workers on a 1P machine and scales at
// two workers per P on larger dispatcher pools. A 4C/4096-idle sweep found
// eight workers faster with better p95/p99 than four, twelve, sixteen or more.
func defaultReactorWorkers(procs int) int {
	if procs < 1 {
		return 1
	}
	workers := procs * 2
	if workers < 3 {
		workers = 3
	}
	if workers > 64 {
		return 64
	}
	return workers
}

// defaultReactorWorkersForMode avoids creating more worker-poller threads than
// Ps. The cross-hardware sweep found 3 workers best at 1C for both modes, while
// 4 pollers beat 12 on 4C uploads; dispatcher-owned small requests use the
// empirically better 2x pool (with a three-worker minimum).
func defaultReactorWorkersForMode(procs int, workerPollerMode bool) int {
	if !workerPollerMode {
		return defaultReactorWorkers(procs)
	}
	if procs < 1 {
		return 1
	}
	if procs > 64 {
		return 64
	}
	return procs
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
	workerPollerMode := os.Getenv("FRAMEWORK_EPOLL_WORKER_POLLER") == "1"
	workers := defaultReactorWorkersForMode(runtime.GOMAXPROCS(0), workerPollerMode)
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
		return r.readyEpollRequest(maxBody, epollReactorConn{Conn: c})
	}, func(c *epoll.Conn) error {
		requestErr := r.serveEpollRequest(server, maxBody, epollReactorConn{Conn: c})
		if errors.Is(requestErr, errReactorWouldBlock) {
			return epoll.ErrWouldBlock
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
	state.reqCtx = &fasthttp.RequestCtx{}
	state.reqCtx.Init2(conn, server.Logger, server.ReduceMemoryUsage)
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
	conn.SetCloseCallback(func() { state.stopTimeout(); r.releaseConnection(state) })
	return nil
}

var errReactorWouldBlock = errors.New("transport: request needs more input")

// readyEpollRequest runs on the epoll dispatcher. It owns incremental HTTP
// framing and retains incomplete bytes on connection state; workers are only
// scheduled after a complete request frame is available.
func (r *Reactor) readyEpollRequest(maxBody int, conn reactorEventConn) bool {
	phase := startTraceRegion("reactor.dispatcher.frame-readiness")
	defer endTraceRegion(phase)
	state, _ := conn.Context().(*reactorConnState)
	if state == nil || state.rejected {
		return false
	}
	state.readyFrame = 0
	state.readyHeaderEnd = -1
	fresh := conn.TakeBuffered()
	if len(state.pending) == 0 {
		state.pending = fresh
	} else if len(fresh) > 0 {
		// If the previous read already completed the header, reserve the
		// request frame before appending this read. Otherwise append may grow
		// the buffer several times before the frame-size hint is applied.
		if state.headerEnd >= 0 {
			frame, _, headerEnd, frameErr := requestFrameLength(state.pending, maxBody)
			combinedLen := len(state.pending) + len(fresh)
			maxFrame := maxRequestFrameBufferSize(maxBody)
			if frameErr == nil && shouldPreallocateRequestBuffer(combinedLen, frame, headerEnd, maxFrame) && cap(state.pending) < frame {
				r.ensureRequestBuffer(conn, state, frame, maxFrame)
			}
		}
		appendRegion := startTraceRegion("reactor.request-buffer.append-copy")
		state.pending = append(state.pending, fresh...)
		endTraceRegion(appendRegion)
		conn.RecycleBuffer(fresh)
	}
	if len(state.pending) == 0 {
		return false
	}
	frame, complete, headerEnd, frameErr := requestFrameLength(state.pending, maxBody)
	if headerEnd >= 0 {
		state.headerEnd = headerEnd
		state.headerScan = headerEnd + 4
	}
	maxFrame := maxRequestFrameBufferSize(maxBody)
	if shouldPreallocateRequestBuffer(len(state.pending), frame, headerEnd, maxFrame) && cap(state.pending) < frame {
		r.ensureRequestBuffer(conn, state, frame, maxFrame)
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
			headerBytes := state.pending[:headerEnd+4]
			bodyArrived := len(state.pending) > len(headerBytes)
			if err := maybeSendContinue(conn, headerBytes, bodyArrived); err != nil {
				_ = conn.Close()
				return false
			}
			state.expectContinue = true
		}
		return false
	}
	state.readyFrame = frame
	state.readyHeaderEnd = headerEnd
	if state.traceTask != nil {
		trace.Log(state.traceCtx, "epoll.queue", "frame-complete")
		trace.Log(state.traceCtx, "dispatcher-worker", "enqueued")
	}
	return true
}

// serveEpollRequest runs in a bounded worker only after the dispatcher has
// identified a complete request frame. It depends only on reactorEventConn,
// not on the concrete epoll.Conn implementation.
func (r *Reactor) serveEpollRequest(server *fasthttp.Server, maxBody int, conn reactorEventConn) error {
	state, _ := conn.Context().(*reactorConnState)
	if state != nil && state.rejected {
		return errReactorWouldBlock
	}
	if state == nil {
		return errors.New("transport: missing accepted-connection state")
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
		maxFrame := maxRequestFrameBufferSize(maxBody)
		if shouldPreallocateRequestBuffer(len(state.pending), frame, headerEnd, maxFrame) && cap(state.pending) < frame {
			r.ensureRequestBuffer(conn, state, frame, maxFrame)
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
			return errReactorWouldBlock
		}
		pipelineRegion := startTraceRegion("reactor.request-buffer.pipeline-copy")
		pipeline := append([]byte(nil), state.pending[frame:]...)
		endTraceRegion(pipelineRegion)
		frameBuffer := state.pending
		state.pending = state.pending[:frame]
		processErr := r.processBytes(server, maxBody, conn, state)
		if cap(frameBuffer) > 64<<10 && frame > headerEnd+4 {
			conn.RecycleBuffer(frameBuffer)
		}
		if processErr != nil {
			return processErr
		}
		state.pending = append(state.pending, pipeline...)
		if len(state.pending) == 0 {
			break
		}
	}
	if conn.ReadError() != nil {
		return conn.Close()
	}
	if len(state.pending) == 0 {
		conn.RecycleBuffer(state.pending)
		state.pending = nil
	}
	return errReactorWouldBlock
}

// shouldPreallocateRequestBuffer waits for useful body progress before
// reserving the full frame. Small uploads grow after 4 KiB; large uploads wait
// for 1/2 of the body so a client that stalls after a small prefix cannot
// reserve the entire configured request limit.
func shouldPreallocateRequestBuffer(pendingLen, frame, headerEnd, maxFrame int) bool {
	if frame <= 0 || headerEnd < 0 || frame > maxFrame {
		return false
	}
	bodyStart := headerEnd + 4
	bodyLen := frame - bodyStart
	if bodyLen <= 0 {
		return false
	}
	threshold := 4 << 10
	if bodyLen > 256<<10 {
		threshold = bodyLen / 2
		if threshold < 4<<10 {
			threshold = 4 << 10
		}
	}
	return pendingLen >= bodyStart+threshold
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
	bodyStart := headerEnd + 4
	contentLength, chunked, headerErr := requestFramingHeaders(data[:headerEnd+2])
	if headerErr != nil {
		return 0, false, headerEnd, headerErr
	}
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

func (c epollReactorConn) Close() error               { return c.Conn.CloseAfterWrite() }
func (c epollReactorConn) Writer() reactorConnWriter  { return epollReactorWriter{Conn: c.Conn} }
func (c epollReactorConn) TakeBuffered() []byte       { return c.Conn.TakeBuffered() }
func (c epollReactorConn) RecycleBuffer(p []byte)     { c.Conn.RecycleBuffer(p) }
func (c epollReactorConn) AcquireBuffer(n int) []byte { return c.Conn.AcquireBuffer(n) }
func (c epollReactorConn) ReadError() error           { return c.Conn.ReadError() }
func (c epollReactorConn) ReadDeadlineActive() bool   { return c.Conn.ReadDeadlineActive() }
func (c epollReactorConn) WriteDeadlineActive() bool  { return c.Conn.WriteDeadlineActive() }
func (c epollReactorConn) Context() any               { return c.Conn.Context() }
func (c epollReactorConn) SetContext(v any)           { c.Conn.SetContext(v) }
func (c epollReactorConn) SetCloseCallback(fn func()) { c.Conn.SetCloseCallback(fn) }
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
func (w epollReactorWriter) Flush() error                      { return nil }

var _ reactorEventConn = epollReactorConn{}
