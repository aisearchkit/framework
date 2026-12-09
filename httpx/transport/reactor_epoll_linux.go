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
	"sync"
	"time"

	"github.com/aisearchkit/framework/httpx/transport/internal/epoll"
	"github.com/valyala/fasthttp"
)

type reactorLoopSet struct {
	mu         sync.Mutex
	listener   net.Listener
	loops      []*epoll.Loop
	closed     bool
	acceptDone chan struct{}
}

func (s *reactorLoopSet) add(loop *epoll.Loop) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.loops = append(s.loops, loop)
	return true
}

func (s *reactorLoopSet) stop(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		if s.listener != nil {
			_ = s.listener.Close()
		}
	}
	loops := append([]*epoll.Loop(nil), s.loops...)
	s.mu.Unlock()

	var firstErr error
	for _, loop := range loops {
		<-loop.Started()
		if err := loop.Shutdown(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *reactorLoopSet) Shutdown(ctx context.Context) error {
	firstErr := s.stop(ctx)
	select {
	case <-s.acceptDone:
	case <-ctx.Done():
		if firstErr == nil {
			firstErr = ctx.Err()
		}
	}
	return firstErr
}

func (s *reactorLoopSet) acceptAndDistribute() error {
	next := 0
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return err
		}
		s.mu.Lock()
		loops := append([]*epoll.Loop(nil), s.loops...)
		s.mu.Unlock()
		accepted := false
		for attempt := 0; attempt < len(loops); attempt++ {
			index := (next + attempt) % len(loops)
			if err := loops[index].SubmitAccepted(conn); err == nil {
				next = (index + 1) % len(loops)
				accepted = true
				break
			}
		}
		if !accepted {
			_ = conn.Close()
			return net.ErrClosed
		}
	}
}

func (r *Reactor) serveNative(server *fasthttp.Server, listener net.Listener) (bool, error) {
	if requiresStandardTransport(server) {
		return false, nil
	}
	if _, ok := listener.(*net.TCPListener); !ok {
		return false, nil
	}
	maxBody := server.MaxRequestBodySize
	if maxBody <= 0 {
		maxBody = fasthttp.DefaultMaxRequestBodySize
	}
	totalWorkers := runtime.GOMAXPROCS(0)
	if totalWorkers < 1 {
		totalWorkers = 1
	}
	if configured := os.Getenv("FRAMEWORK_EPOLL_WORKERS"); configured != "" {
		if value, parseErr := strconv.Atoi(configured); parseErr == nil && value > 0 && value <= 4096 {
			totalWorkers = value
		}
	}
	pollers := runtime.GOMAXPROCS(0)
	if pollers < 1 {
		pollers = 1
	}
	if pollers > 4 {
		pollers = 4
	}
	if pollers > totalWorkers {
		pollers = totalWorkers
	}

	workersPerPoller := (totalWorkers + pollers - 1) / pollers

	r.mu.Lock()
	if r.ipCounts == nil {
		r.ipCounts = make(map[string]int)
	}
	r.mu.Unlock()
	set := &reactorLoopSet{listener: listener, loops: make([]*epoll.Loop, 0, pollers), acceptDone: make(chan struct{})}
	defer close(set.acceptDone)
	r.mu.Lock()
	r.nativeLoop = set
	r.fallback = false
	r.mu.Unlock()

	serveErrors := make(chan error, pollers)
	startedLoops := 0
	for i := 0; i < pollers; i++ {
		loop, err := epoll.New(workersPerPoller)
		if err != nil {
			_ = set.stop(context.Background())
			for j := 0; j < startedLoops; j++ {
				<-serveErrors
			}
			r.mu.Lock()
			if r.nativeLoop == set {
				r.nativeLoop = nil
			}
			r.mu.Unlock()
			return true, err
		}
		if !set.add(loop) {
			break
		}
		go func(loop *epoll.Loop) {
			serveErrors <- loop.ServeAccepted(func(c *epoll.Conn) error {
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
		}(loop)
		<-loop.Started()
		startedLoops++
	}
	if startedLoops == 0 {
		_ = set.stop(context.Background())
		r.mu.Lock()
		if r.nativeLoop == set {
			r.nativeLoop = nil
		}
		r.mu.Unlock()
		return true, nil
	}

	// The main acceptor assigns sockets round-robin. A sub-reactor failure
	// closes the listener, which unblocks Accept and shuts down the whole set.
	firstSubError := make(chan error, 1)
	go func() {
		err := <-serveErrors
		firstSubError <- err
		_ = listener.Close()
	}()
	acceptErr := set.acceptAndDistribute()
	_ = set.stop(context.Background())
	firstErr := <-firstSubError
	for i := 1; i < startedLoops; i++ {
		<-serveErrors
	}
	if acceptErr != nil && !errors.Is(acceptErr, net.ErrClosed) && firstErr == nil {
		firstErr = acceptErr
	}

	r.mu.Lock()
	if r.nativeLoop == set {
		r.nativeLoop = nil
	}
	r.mu.Unlock()
	return true, firstErr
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
	if frame > 0 && headerEnd >= 0 && frame <= 1<<20 &&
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
			return errReactorWouldBlock
		}
		pipelineRegion := startTraceRegion("reactor.request-buffer.pipeline-copy")
		pipeline := append([]byte(nil), state.pending[frame:]...)
		endTraceRegion(pipelineRegion)
		frameBuffer := state.pending
		state.pending = state.pending[:frame]
		processErr := r.processBytes(server, maxBody, conn, state)
		if cap(frameBuffer) > 64<<10 && frame > headerEnd+4 {
			r.releaseRequestBuffer(frameBuffer)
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
		if cap(state.pending) > 64<<10 {
			r.releaseRequestBuffer(state.pending)
		} else {
			conn.RecycleBuffer(state.pending)
		}
		state.pending = nil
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
func (c epollReactorConn) ReadError() error           { return c.Conn.ReadError() }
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
