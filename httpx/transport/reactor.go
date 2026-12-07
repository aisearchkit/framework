package transport

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/netpoll"
	"github.com/valyala/fasthttp"
)

const (
	nativeMaxHeaderBytes  = 64 << 10
	nativeWriteBufferSize = 4 << 10
	timeoutNone           = 0
	timeoutRead           = 1
	timeoutIdle           = 2
)

var nativeReaderPool = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, 4096) }}
var nativeWriterPool = sync.Pool{New: func() any { return bufio.NewWriterSize(io.Discard, nativeWriteBufferSize) }}

func acquireNativeReader(reader io.Reader) *bufio.Reader {
	br := nativeReaderPool.Get().(*bufio.Reader)
	br.Reset(reader)
	return br
}

func releaseNativeReader(br *bufio.Reader) {
	br.Reset(nil)
	nativeReaderPool.Put(br)
}

func acquireNativeWriter(writer io.Writer, size int) (*bufio.Writer, bool) {
	if size <= 0 || size == nativeWriteBufferSize {
		bw := nativeWriterPool.Get().(*bufio.Writer)
		bw.Reset(writer)
		return bw, true
	}
	return bufio.NewWriterSize(writer, size), false
}

func releaseNativeWriter(bw *bufio.Writer, pooled bool) {
	if !pooled {
		return
	}
	bw.Reset(io.Discard)
	nativeWriterPool.Put(bw)
}

// Reactor runs the HTTP/1.x connection state machine from Netpoll read events.
// Unlike ServeConn, a callback consumes only bytes currently available and
// returns when a request is incomplete, so idle keep-alive connections do not
// retain a blocked HTTP worker goroutine.
//
// The fasthttp Request/Response and RequestHandler APIs remain the protocol
// and application compatibility layer. Request bodies are buffered (as they
// are when StreamRequestBody is false); streaming bodies and TLS listeners use
// the standard transport.
type Reactor struct {
	mu       sync.Mutex
	loop     netpoll.EventLoop
	fallback bool
	serving  bool
	active   atomic.Int64
	ipMu     sync.Mutex
	ipCounts map[string]int
	ctxPool  sync.Pool
}

func NewReactor() *Reactor    { return &Reactor{} }
func (*Reactor) Name() string { return "reactor" }

type reactorConnState struct {
	pending        []byte
	headerEnd      int
	headerScan     int
	mu             sync.Mutex
	timer          *time.Timer
	timerMode      int
	counted        bool
	ip             string
	requests       uint64
	input          bytes.Reader
	writer         netpollConnWriter
	rejected       bool
	rejectStatus   int
	expectContinue bool
	requestCtx     *fasthttp.RequestCtx
}

func (s *reactorConnState) armTimeout(conn netpoll.Connection, timeout time.Duration, mode int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if timeout <= 0 {
		if s.timer != nil {
			s.timer.Stop()
		}
		s.timerMode = timeoutNone
		return
	}
	if s.timer == nil {
		s.timer = time.AfterFunc(timeout, func() { _ = conn.Close() })
	} else {
		s.timer.Reset(timeout)
	}
	s.timerMode = mode
}

func (s *reactorConnState) ensureReadTimeout(conn netpoll.Connection, timeout time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.timerMode == timeoutRead {
		return
	}
	if timeout <= 0 {
		if s.timer != nil {
			s.timer.Stop()
		}
		s.timerMode = timeoutNone
		return
	}
	if s.timer == nil {
		s.timer = time.AfterFunc(timeout, func() { _ = conn.Close() })
	} else {
		s.timer.Reset(timeout)
	}
	s.timerMode = timeoutRead
}

func (s *reactorConnState) stopTimeout() {
	s.mu.Lock()
	if s.timer != nil {
		s.timer.Stop()
	}
	s.timerMode = timeoutNone
	s.mu.Unlock()
}

func (r *Reactor) Serve(server *fasthttp.Server, listener net.Listener) error {
	if server == nil || listener == nil {
		return errors.New("transport: reactor requires a server and listener")
	}
	r.mu.Lock()
	if r.serving {
		r.mu.Unlock()
		return errors.New("transport: reactor is already serving")
	}
	r.serving = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.serving = false
		r.fallback = false
		r.loop = nil
		r.mu.Unlock()
	}()
	// Features which require fasthttp's private connection loop are kept on
	// Standard rather than being silently approximated by the native engine.
	if requiresStandardTransport(server) {
		return r.serveFallback(server, listener)
	}
	pollListener, err := netpoll.ConvertListener(listener)
	if err != nil || pollListener == nil {
		return r.serveFallback(server, listener)
	}

	maxBody := server.MaxRequestBodySize
	if maxBody <= 0 {
		maxBody = fasthttp.DefaultMaxRequestBodySize
	}
	r.mu.Lock()
	if r.ipCounts == nil {
		r.ipCounts = make(map[string]int)
	}
	r.mu.Unlock()
	loop, err := netpoll.NewEventLoop(
		func(ctx context.Context, conn netpoll.Connection) error {
			return r.onRequest(ctx, server, maxBody, conn)
		},
		netpoll.WithOnPrepare(func(conn netpoll.Connection) context.Context {
			state := &reactorConnState{headerEnd: -1}
			if server.ReadTimeout > 0 {
				state.armTimeout(conn, server.ReadTimeout, timeoutRead)
			}
			maxConns := server.Concurrency
			if maxConns <= 0 {
				maxConns = fasthttp.DefaultConcurrency
			}
			if r.active.Add(1) > int64(maxConns) {
				r.active.Add(-1)
				state.rejected = true
				state.rejectStatus = fasthttp.StatusServiceUnavailable
				return context.WithValue(context.Background(), reactorStateKey{}, state)
			}
			state.counted = true
			if server.MaxConnsPerIP > 0 {
				state.ip = connectionIP(conn.RemoteAddr())
				r.ipMu.Lock()
				r.ipCounts[state.ip]++
				count := r.ipCounts[state.ip]
				r.ipMu.Unlock()
				if count > server.MaxConnsPerIP {
					state.rejected = true
					state.rejectStatus = fasthttp.StatusTooManyRequests
					r.releaseConnection(state)
				}
			}
			return context.WithValue(context.Background(), reactorStateKey{}, state)
		}),
		netpoll.WithOnConnect(func(ctx context.Context, conn netpoll.Connection) context.Context {
			if state, ok := ctx.Value(reactorStateKey{}).(*reactorConnState); ok && state != nil && state.rejected {
				message := "Service Unavailable"
				if state.rejectStatus == fasthttp.StatusTooManyRequests {
					message = "Too Many Requests"
				}
				_ = writeHTTPError(conn, state.rejectStatus, message)
			}
			return ctx
		}),
		netpoll.WithOnDisconnect(func(ctx context.Context, conn netpoll.Connection) {
			if state, ok := ctx.Value(reactorStateKey{}).(*reactorConnState); ok && state != nil {
				if server.ReadTimeout > 0 || server.IdleTimeout > 0 {
					state.stopTimeout()
				}
				state.mu.Lock()
				ctx := state.requestCtx
				state.requestCtx = nil
				state.mu.Unlock()
				if ctx != nil {
					r.releaseRequestContext(server, ctx)
				}
				r.releaseConnection(state)
			}
		}),
	)
	if err != nil {
		return r.serveFallback(server, listener)
	}

	r.mu.Lock()
	r.loop = loop
	r.fallback = false
	r.mu.Unlock()
	return loop.Serve(pollListener)
}

type reactorStateKey struct{}

func requiresStandardTransport(server *fasthttp.Server) bool {
	return server.StreamRequestBody || server.HeaderReceived != nil ||
		server.ContinueHandler != nil || server.ExpectHandler != nil ||
		server.ConnState != nil || server.FormValueFunc != nil ||
		server.ErrorHandler != nil || server.GetOnly ||
		server.DisablePreParseMultipartForm || server.SleepWhenConcurrencyLimitsExceeded > 0 ||
		server.ReadBufferSize > 0 || server.TCPKeepalive || server.TCPKeepalivePeriod > 0 ||
		server.LazyRequestTime || server.LogAllErrors || server.SecureErrorLogMessage
}

func connectionIP(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(addr.String())
	if err == nil {
		return host
	}
	return strings.TrimSpace(addr.String())
}

func (r *Reactor) releaseConnection(state *reactorConnState) {
	state.mu.Lock()
	counted, ip := state.counted, state.ip
	state.counted = false
	state.mu.Unlock()
	if !counted {
		return
	}
	r.active.Add(-1)
	if ip != "" {
		r.ipMu.Lock()
		if r.ipCounts[ip] <= 1 {
			delete(r.ipCounts, ip)
		} else {
			r.ipCounts[ip]--
		}
		r.ipMu.Unlock()
	}
}

func (r *Reactor) serveFallback(server *fasthttp.Server, listener net.Listener) error {
	r.mu.Lock()
	r.loop = nil
	r.fallback = true
	r.mu.Unlock()
	err := server.Serve(listener)
	r.mu.Lock()
	r.fallback = false
	r.mu.Unlock()
	return err
}

func (r *Reactor) onRequest(ctx context.Context, server *fasthttp.Server, maxBody int, conn netpoll.Connection) error {
	state, ok := ctx.Value(reactorStateKey{}).(*reactorConnState)
	if !ok || state == nil {
		_ = conn.Close()
		return errors.New("transport: missing per-connection reactor state")
	}
	if state.rejected {
		return nil
	}
	if len(state.pending) == 0 && (server.ReadTimeout > 0 || server.IdleTimeout > 0) {
		state.ensureReadTimeout(conn, server.ReadTimeout)
	}
	return r.consumeAvailable(server, maxBody, conn, state)
}

func (r *Reactor) consumeAvailable(server *fasthttp.Server, maxBody int, conn netpoll.Connection, state *reactorConnState) error {
	reader := conn.Reader()
	n := reader.Len()
	if n == 0 {
		return nil
	}
	chunk, err := reader.Next(n)
	if err != nil {
		_ = conn.Close()
		return err
	}
	// Append copies the Netpoll-owned slice into the connection's incremental
	// parser buffer before Release invalidates the source view.
	state.pending = append(state.pending, chunk...)
	if err := reader.Release(); err != nil {
		_ = conn.Close()
		return err
	}
	return r.processBytes(server, maxBody, conn, state)
}

func (r *Reactor) processBytes(server *fasthttp.Server, maxBody int, conn netpoll.Connection, state *reactorConnState) error {
	maxBuffered := maxBody
	const overhead = 2 * nativeMaxHeaderBytes
	maxInt := int(^uint(0) >> 1)
	if maxBuffered > maxInt-overhead {
		maxBuffered = maxInt
	} else {
		maxBuffered += overhead
	}
	for len(state.pending) > 0 {
		if len(state.pending) > maxBuffered {
			return writeHTTPError(conn, fasthttp.StatusRequestEntityTooLarge, "Payload Too Large")
		}
		if state.headerEnd < 0 {
			start := state.headerScan - 3
			if start < 0 {
				start = 0
			}
			if offset := bytes.Index(state.pending[start:], []byte("\r\n\r\n")); offset >= 0 {
				state.headerEnd = start + offset
			} else {
				state.headerScan = len(state.pending)
				if len(state.pending) > nativeMaxHeaderBytes {
					return writeHTTPError(conn, fasthttp.StatusRequestHeaderFieldsTooLarge, "Request Header Fields Too Large")
				}
				return nil
			}
		}
		headerEnd := state.headerEnd
		if headerEnd+4 > nativeMaxHeaderBytes {
			return writeHTTPError(conn, fasthttp.StatusRequestHeaderFieldsTooLarge, "Request Header Fields Too Large")
		}
		if !state.expectContinue {
			if err := maybeSendContinue(conn, state.pending[:headerEnd+4], len(state.pending) > headerEnd+4); err != nil {
				_ = conn.Close()
				return err
			}
			state.expectContinue = true
		}

		ctx := r.acquireRequestContext(server, conn, state)
		state.input.Reset(state.pending)
		br := acquireNativeReader(&state.input)
		err := ctx.Request.ReadLimitBody(br, maxBody)
		consumed := len(state.pending) - state.input.Len() - br.Buffered()
		releaseNativeReader(br)
		if err != nil {
			if isIncompleteRequestError(err) {
				r.storeRequestContext(server, state, conn, ctx)
				return nil
			}
			r.releaseRequestContext(server, ctx)
			if errors.Is(err, fasthttp.ErrBodyTooLarge) {
				return writeHTTPError(conn, fasthttp.StatusRequestEntityTooLarge, "Payload Too Large")
			}
			return writeBadRequest(conn)
		}
		if consumed <= 0 {
			r.releaseRequestContext(server, ctx)
			return writeBadRequest(conn)
		}
		if server.ReadTimeout > 0 || server.IdleTimeout > 0 {
			state.stopTimeout()
		}
		closeAfterResponse := ctx.Request.Header.ConnectionClose() || server.DisableKeepalive ||
			(server.MaxRequestsPerConn > 0 && state.requests+1 >= uint64(server.MaxRequestsPerConn))
		state.writer.conn = conn
		shouldClose, serveErr := r.serveNativeRequest(server, conn, ctx, closeAfterResponse, &state.writer)
		if serveErr != nil {
			_ = conn.Close()
			return serveErr
		}
		state.requests++
		state.expectContinue = false
		remaining := len(state.pending) - consumed
		if remaining > 0 {
			// Compact pipelined bytes in place so future requests retain capacity.
			copy(state.pending, state.pending[consumed:])
			state.pending = state.pending[:remaining]
		} else {
			state.pending = state.pending[:0]
		}
		state.headerEnd = -1
		state.headerScan = 0
		if shouldClose {
			_ = conn.Close()
			return nil
		}
		if server.ReadTimeout > 0 || server.IdleTimeout > 0 {
			if len(state.pending) == 0 {
				idleTimeout := server.IdleTimeout
				if idleTimeout <= 0 {
					idleTimeout = server.ReadTimeout
				}
				state.armTimeout(conn, idleTimeout, timeoutIdle)
			} else {
				state.armTimeout(conn, server.ReadTimeout, timeoutRead)
			}
		}
	}
	return nil
}

func isIncompleteRequestError(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	// Some fasthttp fixed-length and chunked readers return plain errors
	// containing EOF instead of wrapping io.ErrUnexpectedEOF.
	return err != nil && strings.Contains(err.Error(), "EOF")
}

func maybeSendContinue(conn netpoll.Connection, headerBytes []byte, bodyAlreadyArrived bool) error {
	if bodyAlreadyArrived || !containsExpectHeader(headerBytes) {
		return nil
	}
	requestHeader := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(requestHeader)
	br := bufio.NewReader(bytes.NewReader(headerBytes))
	if err := requestHeader.Header.Read(br); err != nil {
		return err
	}
	if !strings.EqualFold(strings.TrimSpace(string(requestHeader.Header.Peek("Expect"))), "100-continue") {
		return nil
	}
	contentLength := requestHeader.Header.ContentLength()
	if contentLength == 0 {
		return nil
	}
	writer := conn.Writer()
	if _, err := writer.WriteBinary([]byte("HTTP/1.1 100 Continue\r\n\r\n")); err != nil {
		return err
	}
	return writer.Flush()
}

func containsExpectHeader(header []byte) bool {
	const name = "expect:"
	for i := 0; i+len(name) <= len(header); i++ {
		if header[i] != '\n' {
			continue
		}
		start := i + 1
		if start+len(name) > len(header) {
			return false
		}
		match := true
		for j := range name {
			c := header[start+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != name[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func (r *Reactor) acquireRequestContext(server *fasthttp.Server, conn netpoll.Connection, state *reactorConnState) *fasthttp.RequestCtx {
	state.mu.Lock()
	ctx := state.requestCtx
	state.requestCtx = nil
	state.mu.Unlock()
	if ctx == nil {
		if pooled := r.ctxPool.Get(); pooled != nil {
			ctx = pooled.(*fasthttp.RequestCtx)
		} else {
			ctx = &fasthttp.RequestCtx{}
		}
	}
	ctx.Request.Reset()
	ctx.Response.Reset()
	ctx.Init2(conn, server.Logger, server.ReduceMemoryUsage)
	return ctx
}

func (r *Reactor) storeRequestContext(server *fasthttp.Server, state *reactorConnState, conn netpoll.Connection, ctx *fasthttp.RequestCtx) {
	if !conn.IsActive() {
		r.releaseRequestContext(server, ctx)
		return
	}
	state.mu.Lock()
	if conn.IsActive() {
		state.requestCtx = ctx
		ctx = nil
	}
	state.mu.Unlock()
	if ctx != nil {
		r.releaseRequestContext(server, ctx)
	}
}

func (r *Reactor) releaseRequestContext(server *fasthttp.Server, ctx *fasthttp.RequestCtx) {
	ctx.Request.Reset()
	ctx.Response.Reset()
	// Detach the connection before returning the context to the bounded pool.
	ctx.Init2(nil, server.Logger, server.ReduceMemoryUsage)
	r.ctxPool.Put(ctx)
}

func (r *Reactor) serveNativeRequest(server *fasthttp.Server, conn netpoll.Connection, ctx *fasthttp.RequestCtx, closeAfterResponse bool, output io.Writer) (bool, error) {
	reusable := false
	defer func() {
		if reusable {
			r.releaseRequestContext(server, ctx)
		}
	}()
	ctx.Response.Header.SetProtocol(ctx.Request.Header.Protocol())
	if server.Handler != nil {
		server.Handler(ctx)
	} else {
		ctx.Error("Not Found", fasthttp.StatusNotFound)
	}
	// fasthttp requires contexts retained by asynchronous handlers to use
	// TimeoutError. Such contexts cannot be recycled by this event-loop path.
	if ctx.Hijacked() {
		reusable = false
		return true, errors.New("transport: RequestCtx hijacking is not supported by native reactor")
	}
	if ctx.Request.Header.IsHead() {
		ctx.Response.SkipBody = true
	}
	if err := ctx.SetReadDeadline(time.Time{}); errors.Is(err, fasthttp.ErrDeadlineUpdatesDisabled) {
		reusable = false
		return true, errors.New("transport: RequestCtx timeout handling is not supported by native reactor")
	}
	reusable = true
	if closeAfterResponse {
		ctx.Response.Header.SetConnectionClose()
	} else if !ctx.Request.Header.IsHTTP11() {
		ctx.Response.Header.Set("Connection", "keep-alive")
	}
	if ctx.Response.Header.Peek("Server") == nil {
		name := server.Name
		if name == "" {
			name = "fasthttp"
		}
		ctx.Response.Header.SetServer(name)
	}
	if server.WriteTimeout > 0 {
		if err := conn.SetWriteTimeout(server.WriteTimeout); err != nil {
			return true, err
		}
	}
	writer, pooled := acquireNativeWriter(output, server.WriteBufferSize)
	writeErr := ctx.Response.Write(writer)
	if writeErr == nil {
		writeErr = writer.Flush()
	}
	if writeErr != nil {
		// A failed Netpoll flush may leave output slices attached to the
		// connection. Do not recycle this bufio buffer until the connection
		// teardown releases those slices.
		return true, writeErr
	}
	releaseNativeWriter(writer, pooled)
	_ = ctx.SetWriteDeadline(time.Time{})
	_ = conn.SetWriteTimeout(0)
	return ctx.Response.Header.ConnectionClose(), nil
}

type netpollConnWriter struct{ conn netpoll.Connection }

func (w netpollConnWriter) Write(p []byte) (int, error) {
	writer := w.conn.Writer()
	// WriteBinary can reference large slices without copying. Netpoll Flush
	// waits until the output buffer is fully drained before returning, so a
	// successfully flushed fasthttp bufio buffer can then be safely recycled.
	n, err := writer.WriteBinary(p)
	if err != nil {
		return n, err
	}
	if err := writer.Flush(); err != nil {
		return n, err
	}
	return n, nil
}

func writeBadRequest(conn netpoll.Connection) error {
	return writeHTTPError(conn, fasthttp.StatusBadRequest, "Bad Request")
}

func writeHTTPError(conn netpoll.Connection, status int, message string) error {
	body := []byte(message)
	var response bytes.Buffer
	response.WriteString("HTTP/1.1 ")
	response.WriteString(strconv.Itoa(status))
	response.WriteByte(' ')
	response.WriteString(message)
	response.WriteString("\r\nConnection: close\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: ")
	response.WriteString(strconv.Itoa(len(body)))
	response.WriteString("\r\n\r\n")
	response.Write(body)
	writer := conn.Writer()
	if _, err := writer.WriteBinary(response.Bytes()); err != nil {
		_ = conn.Close()
		return err
	}
	if err := writer.Flush(); err != nil {
		_ = conn.Close()
		return err
	}
	return conn.Close()
}

func (r *Reactor) Shutdown(ctx context.Context, server *fasthttp.Server) error {
	r.mu.Lock()
	loop, fallback := r.loop, r.fallback
	r.mu.Unlock()
	if fallback {
		err := server.ShutdownWithContext(ctx)
		if err == nil {
			r.mu.Lock()
			r.fallback = false
			r.mu.Unlock()
		}
		return err
	}
	if loop != nil {
		err := loop.Shutdown(ctx)
		if err == nil {
			r.mu.Lock()
			if r.loop == loop {
				r.loop = nil
			}
			r.mu.Unlock()
		}
		return err
	}
	return nil
}
