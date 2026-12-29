package transport

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"net"
	"os"
	"runtime/trace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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

// Reactor runs the HTTP/1.x connection state machine from native epoll read events.
// Unlike ServeConn, a callback consumes only bytes currently available and
// returns when a request is incomplete, so idle keep-alive connections do not
// retain a blocked HTTP worker goroutine.
//
// The fasthttp Request/Response and RequestHandler APIs remain the protocol
// and application compatibility layer. Request bodies are buffered (as they
// are when StreamRequestBody is false); streaming bodies and TLS listeners use
// the standard transport.
type Reactor struct {
	mu                        sync.Mutex
	nativeLoop                interface{ Shutdown(context.Context) error }
	fallback                  bool
	serving                   bool
	active                    atomic.Int64
	ipMu                      sync.Mutex
	ipCounts                  map[string]int
	ctxPool                   sync.Pool
	statsEnabled              bool
	frameReadyCalls           atomic.Uint64
	frameReadyBytes           atomic.Uint64
	requestFrames             atomic.Uint64
	requestFrameBytes         atomic.Uint64
	requestBodyRawBytes       atomic.Uint64
	requestBodyParsedBytes    atomic.Uint64
	requestBodyParsedRequests atomic.Uint64
	pipelineCopyBytes         atomic.Uint64
	responseHandlerLatency    [32]atomic.Uint64
	responseSerializeLatency  [32]atomic.Uint64
	responseFlushLatency      [32]atomic.Uint64
}

func recordReactorPhase(hist *[32]atomic.Uint64, duration uint64) {
	bucket := bits.Len64(duration)
	if bucket >= len(hist) {
		bucket = len(hist) - 1
	}
	hist[bucket].Add(1)
}

func reportReactorPhase(name string, hist *[32]atomic.Uint64) {
	var total uint64
	for i := range hist {
		total += hist[i].Load()
	}
	if total == 0 {
		return
	}
	percentile := func(q float64) uint64 {
		target := uint64(float64(total) * q)
		if target == 0 {
			target = 1
		}
		var seen uint64
		for i := range hist {
			seen += hist[i].Load()
			if seen >= target {
				if i >= 63 {
					return ^uint64(0)
				}
				return uint64(1) << i
			}
		}
		return 0
	}
	fmt.Fprintf(os.Stderr, "reactor-response-phase name=%s samples=%d p50_upper_ns=%d p95_upper_ns=%d p99_upper_ns=%d\n", name, total, percentile(.50), percentile(.95), percentile(.99))
}

func NewReactor() *Reactor    { return &Reactor{statsEnabled: os.Getenv("FRAMEWORK_EPOLL_STATS") == "1"} }
func (*Reactor) Name() string { return "reactor" }

type reactorConnState struct {
	context.Context
	pending           []byte
	pendingBase       []byte // owning buffer retained while pipelined frames are consumed
	headerEnd         int
	headerScan        int
	readyFrame        int
	readyHeaderEnd    int
	expectedFrame     int
	expectedHeaderEnd int
	mu                sync.Mutex
	timer             *time.Timer
	timerMode         int
	counted           bool
	ip                string
	requests          uint64
	traceCtx          context.Context
	traceTask         *trace.Task
	input             bytes.Reader
	bodyReader        reactorRequestBodyReader
	writer            reactorConnWriterAdapter
	headerCtx         *fasthttp.RequestCtx
	expectContinue    bool
	rejected          bool
}

func (s *reactorConnState) armTimeout(conn reactorConn, timeout time.Duration, mode int) {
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

func (s *reactorConnState) stopTimeout() {
	s.mu.Lock()
	if s.timer != nil {
		s.timer.Stop()
	}
	s.timerMode = timeoutNone
	s.mu.Unlock()
}

func (s *reactorConnState) storeHeaderContext(ctx *fasthttp.RequestCtx) {
	s.mu.Lock()
	s.headerCtx = ctx
	s.mu.Unlock()
}

func (s *reactorConnState) peekHeaderContext() *fasthttp.RequestCtx {
	s.mu.Lock()
	ctx := s.headerCtx
	s.mu.Unlock()
	return ctx
}

func (s *reactorConnState) takeHeaderContext() *fasthttp.RequestCtx {
	s.mu.Lock()
	ctx := s.headerCtx
	s.headerCtx = nil
	s.mu.Unlock()
	return ctx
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
		r.mu.Unlock()
	}()
	// Linux uses the native epoll data path. Other platforms deliberately
	// fall back to fasthttp Standard until a native kqueue backend exists.
	if handled, nativeErr := r.serveNative(server, listener); handled {
		return nativeErr
	}
	// Unsupported features and non-Linux platforms use Standard explicitly.
	// Unsupported configurations are handled by the Standard fallback.
	return r.serveFallback(server, listener)

}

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

func (r *Reactor) ensureRequestBuffer(conn reactorEventConn, state *reactorConnState, required int) {
	if required <= cap(state.pending) || required <= 0 || required > 1<<20 {
		return
	}
	old := state.pending
	oldBase := state.pendingBase
	if len(oldBase) == 0 && cap(oldBase) == 0 {
		oldBase = old
	}
	var next []byte
	if allocator, ok := conn.(interface{ AcquireBuffer(int) []byte }); ok {
		next = allocator.AcquireBuffer(required)[:len(old)]
	} else {
		next = make([]byte, len(old), required)
	}
	copyRegion := startTraceRegion("reactor.request-buffer.grow-copy")
	copy(next, old)
	endTraceRegion(copyRegion)
	state.pending = next
	state.pendingBase = next
	conn.RecycleBuffer(oldBase)
}

func (r *Reactor) serveFallback(server *fasthttp.Server, listener net.Listener) error {
	r.mu.Lock()
	r.fallback = true
	r.mu.Unlock()
	err := server.Serve(listener)
	r.mu.Lock()
	r.fallback = false
	r.mu.Unlock()
	return err
}

// reactorRequestBodyReader serves any bytes already collected while a header
// was fragmented, and never performs network reads itself on the epoll backend.
type reactorRequestBodyReader struct {
	prefix []byte
	offset int
}

func (r *reactorRequestBodyReader) reset(prefix []byte) {
	r.prefix = prefix
	r.offset = 0
}

func (r *reactorRequestBodyReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.offset < len(r.prefix) {
		n := copy(p, r.prefix[r.offset:])
		r.offset += n
		return n, nil
	}
	// The event loop only schedules complete HTTP frames. Body parsing must
	// therefore consume the frame-owned prefix and never wait on the socket.
	return 0, io.EOF
}

func (r *Reactor) processBytes(server *fasthttp.Server, maxBody int, conn reactorConn, state *reactorConnState) error {
	phase := startTraceRegion("reactor.processBytes")
	defer endTraceRegion(phase)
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
		headerBytes := headerEnd + 4
		if headerBytes > nativeMaxHeaderBytes {
			return writeHTTPError(conn, fasthttp.StatusRequestHeaderFieldsTooLarge, "Request Header Fields Too Large")
		}
		ctx := state.takeHeaderContext()
		if ctx == nil {
			ctx = r.acquireRequestContext(server, conn)
			state.input.Reset(state.pending[:headerBytes])
			headerReader := acquireNativeReader(&state.input)
			headerRegion := startTraceRegion("reactor.request.header-read-parse")
			err := ctx.Request.Header.Read(headerReader)
			endTraceRegion(headerRegion)
			releaseNativeReader(headerReader)
			state.input.Reset(nil)
			if err != nil {
				r.releaseRequestContext(server, ctx)
				return writeBadRequest(conn)
			}
		}
		if !state.expectContinue {
			bodyAlreadyArrived := len(state.pending) > headerBytes
			if err := maybeSendContinueParsed(conn, state.pending[:headerBytes], bodyAlreadyArrived, &ctx.Request.Header); err != nil {
				_ = conn.Close()
				return err
			}
			state.expectContinue = true
		}
		var err error
		bodyPrefix := state.pending[headerBytes:]
		contentLength := ctx.Request.Header.ContentLength()
		if contentLength == -2 || contentLength == 0 {
			// No request body: compact any pipelined bytes in place and retain
			// the small per-connection parser buffer for the next request.
			copy(state.pending, bodyPrefix)
			state.pending = state.pending[:len(bodyPrefix)]
			bodyRegion := startTraceRegion("reactor.request.body-parse")
			err = ctx.Request.ContinueReadBody(nil, maxBody)
			endTraceRegion(bodyRegion)
		} else {
			// Keep the connection buffer alive through the handler. For ordinary
			// Content-Length bodies, fasthttp can reference these immutable bytes
			// directly instead of copying them through bufio.Reader into bodyBuf.
			// Multipart form parsing still uses ContinueReadBody so fasthttp can
			// populate its parsed form/file representation as Standard does.
			isMultipart := len(ctx.Request.Header.MultipartFormBoundary()) > 0 &&
				len(ctx.Request.Header.Peek("Content-Encoding")) == 0
			if contentLength > 0 && !isMultipart {
				if r.statsEnabled {
					r.requestBodyRawBytes.Add(uint64(len(bodyPrefix)))
				}
				bodyRegion := startTraceRegion("reactor.request.body-attach-raw")
				ctx.Request.SetBodyRaw(bodyPrefix)
				endTraceRegion(bodyRegion)
				if cap(state.pending) <= 128<<10 {
					state.pending = state.pending[:0]
				} else {
					state.pending = nil
				}
			} else {
				if r.statsEnabled {
					r.requestBodyParsedRequests.Add(1)
					r.requestBodyParsedBytes.Add(uint64(len(bodyPrefix)))
				}
				// Chunked and multipart bodies require fasthttp's body decoder.
				if cap(state.pending) <= 128<<10 {
					state.pending = state.pending[:0]
				} else {
					state.pending = nil
				}
				state.bodyReader.reset(bodyPrefix)
				bodyReader := acquireNativeReader(&state.bodyReader)
				bodyRegion := startTraceRegion("reactor.request.body-parse")
				err = ctx.Request.ContinueReadBody(bodyReader, maxBody)
				endTraceRegion(bodyRegion)
				if buffered := bodyReader.Buffered(); buffered > 0 {
					leftover, _ := bodyReader.Peek(buffered)
					state.pending = append(state.pending, leftover...)
				}
				if state.bodyReader.offset < len(state.bodyReader.prefix) {
					state.pending = append(state.pending, state.bodyReader.prefix[state.bodyReader.offset:]...)
				}
				releaseNativeReader(bodyReader)
				state.bodyReader.reset(nil)
			}
		}
		if err != nil {
			r.releaseRequestContext(server, ctx)
			if errors.Is(err, fasthttp.ErrBodyTooLarge) {
				return writeHTTPError(conn, fasthttp.StatusRequestEntityTooLarge, "Payload Too Large")
			}
			return writeBadRequest(conn)
		}

		shouldClose, serveErr := r.serveParsedRequest(server, conn, state, ctx)
		r.releaseRequestContext(server, ctx)
		if serveErr != nil {
			_ = conn.Close()
			return serveErr
		}
		if shouldClose {
			_ = conn.Close()
			return nil
		}
		if len(state.pending) == 0 {
			return nil
		}
	}
	return nil
}

func (r *Reactor) serveParsedRequest(server *fasthttp.Server, conn reactorConn, state *reactorConnState, ctx *fasthttp.RequestCtx) (bool, error) {
	phase := startTraceRegion("reactor.serveParsedRequest")
	defer endTraceRegion(phase)
	if server.ReadTimeout > 0 || server.IdleTimeout > 0 {
		state.stopTimeout()
	}
	closeAfterResponse := ctx.Request.Header.ConnectionClose() || server.DisableKeepalive ||
		(server.MaxRequestsPerConn > 0 && state.requests+1 >= uint64(server.MaxRequestsPerConn))
	state.writer.conn = conn
	shouldClose, err := r.serveNativeRequest(server, conn, ctx, closeAfterResponse, &state.writer)
	if err != nil {
		return true, err
	}
	state.requests++
	state.expectContinue = false
	state.headerEnd = -1
	state.headerScan = 0
	state.expectedFrame = 0
	state.expectedHeaderEnd = -1
	if shouldClose {
		return true, nil
	}
	if len(state.pending) == 0 && (server.ReadTimeout > 0 || server.IdleTimeout > 0) {
		idleTimeout := server.IdleTimeout
		if idleTimeout <= 0 {
			idleTimeout = server.ReadTimeout
		}
		state.armTimeout(conn, idleTimeout, timeoutIdle)
	}
	return false, nil
}

func maybeSendContinue(conn reactorConn, headerBytes []byte, bodyAlreadyArrived bool) error {
	if bodyAlreadyArrived || !containsExpectHeader(headerBytes) {
		return nil
	}
	requestHeader := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(requestHeader)
	br := bufio.NewReader(bytes.NewReader(headerBytes))
	if err := requestHeader.Header.Read(br); err != nil {
		return err
	}
	return maybeSendContinueParsed(conn, headerBytes, bodyAlreadyArrived, &requestHeader.Header)
}

func maybeSendContinueParsed(conn reactorConn, headerBytes []byte, bodyAlreadyArrived bool, header *fasthttp.RequestHeader) error {
	if bodyAlreadyArrived || !containsExpectHeader(headerBytes) {
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(string(header.Peek("Expect"))), "100-continue") {
		return nil
	}
	if header.ContentLength() == 0 {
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

func (r *Reactor) acquireRequestContext(server *fasthttp.Server, conn reactorConn) *fasthttp.RequestCtx {
	phase := startTraceRegion("reactor.requestctx.acquire-init")
	defer endTraceRegion(phase)
	var ctx *fasthttp.RequestCtx
	if pooled := r.ctxPool.Get(); pooled != nil {
		ctx = pooled.(*fasthttp.RequestCtx)
	} else {
		ctx = &fasthttp.RequestCtx{}
	}
	ctx.Request.Reset()
	ctx.Response.Reset()
	ctx.Init2(conn, server.Logger, server.ReduceMemoryUsage)
	return ctx
}

func (r *Reactor) releaseRequestContext(server *fasthttp.Server, ctx *fasthttp.RequestCtx) {
	phase := startTraceRegion("reactor.requestctx.reset-release")
	defer endTraceRegion(phase)
	ctx.Request.Reset()
	ctx.Response.Reset()
	// Detach the connection before returning the context to the shared pool.
	ctx.Init2(nil, server.Logger, server.ReduceMemoryUsage)
	r.ctxPool.Put(ctx)
}

func (r *Reactor) serveNativeRequest(server *fasthttp.Server, conn reactorConn, ctx *fasthttp.RequestCtx, closeAfterResponse bool, output io.Writer) (bool, error) {
	phase := startTraceRegion("reactor.serveNativeRequest")
	defer endTraceRegion(phase)
	ctx.Response.Header.SetProtocol(ctx.Request.Header.Protocol())
	if server.Handler != nil {
		var handlerStarted time.Time
		if r.statsEnabled {
			handlerStarted = time.Now()
		}
		handlerRegion := startTraceRegion("reactor.middleware-handler")
		server.Handler(ctx)
		endTraceRegion(handlerRegion)
		if r.statsEnabled {
			recordReactorPhase(&r.responseHandlerLatency, uint64(time.Since(handlerStarted)))
		}
	} else {
		ctx.Error("Not Found", fasthttp.StatusNotFound)
	}
	// fasthttp requires contexts retained by asynchronous handlers to use
	// TimeoutError. Such contexts cannot be recycled by this event-loop path.
	if ctx.Hijacked() {
		return true, errors.New("transport: RequestCtx hijacking is not supported by native reactor")
	}
	if ctx.Request.Header.IsHead() {
		ctx.Response.SkipBody = true
	}
	if deadlines, ok := conn.(interface{ ReadDeadlineActive() bool }); !ok || deadlines.ReadDeadlineActive() {
		if err := ctx.SetReadDeadline(time.Time{}); errors.Is(err, fasthttp.ErrDeadlineUpdatesDisabled) {
			return true, errors.New("transport: RequestCtx timeout handling is not supported by native reactor")
		}
	}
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
	if adapter, ok := output.(*reactorConnWriterAdapter); ok {
		// fasthttp stream writers deliberately flush between chunks. Preserve
		// that behavior; ordinary buffered responses are batch-flushed below.
		adapter.flushOnWrite = ctx.Response.IsBodyStream()
		adapter.directFlushed = false
		adapter.directAllowed = false
	}
	writer, pooled := acquireNativeWriter(output, server.WriteBufferSize)
	if adapter, ok := output.(*reactorConnWriterAdapter); ok {
		// Bypass the bufio adapter when the complete response fits in one write.
		// Otherwise keep headers and body together for a single socket write.
		adapter.directAllowed = !ctx.Response.IsBodyStream() &&
			len(ctx.Response.Body())+ctx.Response.Header.Len()+128 <= writer.Size()
	}
	var serializeStarted time.Time
	if r.statsEnabled {
		serializeStarted = time.Now()
	}
	serializeRegion := startTraceRegion("reactor.response.serialize")
	writeErr := ctx.Response.Write(writer)
	endTraceRegion(serializeRegion)
	if r.statsEnabled {
		recordReactorPhase(&r.responseSerializeLatency, uint64(time.Since(serializeStarted)))
	}
	if writeErr == nil {
		var flushStarted time.Time
		if r.statsEnabled {
			flushStarted = time.Now()
		}
		outputRegion := startTraceRegion("reactor.response.output-queue")
		writeErr = writer.Flush()
		endTraceRegion(outputRegion)
		if r.statsEnabled {
			recordReactorPhase(&r.responseFlushLatency, uint64(time.Since(flushStarted)))
		}
	}
	if writeErr == nil {
		// A short response may have gone through Conn.Write directly. The
		// epoll writer has no deferred output queue to flush.
		if adapter, ok := output.(*reactorConnWriterAdapter); !ok || !adapter.directFlushed {
			writeErr = conn.Writer().Flush()
		}
	}
	if writeErr != nil {
		// Do not recycle a writer buffer after a failed socket write; its
		// contents may still be referenced by the error path.
		return true, writeErr
	}
	releaseNativeWriter(writer, pooled)
	// RequestCtx.SetWriteDeadline already clears the connection deadline.
	// Calling SetWriteTimeout(0) here would repeat the same lock/timer work.
	if deadlines, ok := conn.(interface{ WriteDeadlineActive() bool }); !ok || deadlines.WriteDeadlineActive() {
		_ = ctx.SetWriteDeadline(time.Time{})
	}
	return ctx.Response.Header.ConnectionClose(), nil
}

type reactorConnWriterAdapter struct {
	conn          reactorConn
	flushOnWrite  bool
	directAllowed bool
	directFlushed bool
}

func (w *reactorConnWriterAdapter) Write(p []byte) (int, error) {
	writer := w.conn.Writer()
	// For a response known to fit in one bufio flush, write directly to the
	// connection and avoid a second adapter flush.
	if w.directAllowed && !w.directFlushed {
		var n int
		var err error
		if owned, ok := w.conn.(interface{ WriteOwned([]byte) (int, error) }); ok {
			n, err = owned.WriteOwned(p)
		} else {
			n, err = w.conn.Write(p)
		}
		if err == nil {
			w.directFlushed = true
		}
		return n, err
	}
	if w.flushOnWrite {
		// A streamed response can deliberately block between chunks. In the
		// owner-poller path, queueing this write until the handler returns
		// defeats Flush semantics (the handler may be waiting for the peer).
		// Use the serialized owner's direct-write entry point so each flushed
		// chunk reaches the socket before the handler continues.
		if owned, ok := w.conn.(interface{ WriteOwned([]byte) (int, error) }); ok {
			n, err := owned.WriteOwned(p)
			if err != nil {
				return n, err
			}
			return n, writer.Flush()
		}
		n, err := writer.WriteBinary(p)
		if err != nil {
			return n, err
		}
		return n, writer.Flush()
	}
	return writer.WriteBinary(p)
}

func writeBadRequest(conn reactorConn) error {
	return writeHTTPError(conn, fasthttp.StatusBadRequest, "Bad Request")
}

func writeHTTPError(conn reactorConn, status int, message string) error {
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
	nativeLoop, fallback := r.nativeLoop, r.fallback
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
	if nativeLoop != nil {
		err := nativeLoop.Shutdown(ctx)
		if err == nil {
			if r.statsEnabled {
				fmt.Fprintf(os.Stderr, "reactor-upload-path frames=%d frame_bytes=%d frame_ready_calls=%d frame_ready_bytes=%d body_raw_attach_bytes=%d body_parser_bytes=%d body_parser_requests=%d pipeline_copy_bytes=%d\n", r.requestFrames.Load(), r.requestFrameBytes.Load(), r.frameReadyCalls.Load(), r.frameReadyBytes.Load(), r.requestBodyRawBytes.Load(), r.requestBodyParsedBytes.Load(), r.requestBodyParsedRequests.Load(), r.pipelineCopyBytes.Load())
				reportReactorPhase("handler", &r.responseHandlerLatency)
				reportReactorPhase("serialize", &r.responseSerializeLatency)
				reportReactorPhase("flush", &r.responseFlushLatency)
			}
			r.mu.Lock()
			if r.nativeLoop == nativeLoop {
				r.nativeLoop = nil
			}
			r.mu.Unlock()
		}
		return err
	}

	return nil
}
