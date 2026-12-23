package httpx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/aisearchkit/framework/httpx/transport"
	"github.com/aisearchkit/framework/logging"
	"github.com/valyala/fasthttp"
)

type Handler func(*Context) error
type Middleware func(Handler) Handler

type Config struct {
	Name    string
	Server  *fasthttp.Server
	Logger  *slog.Logger
	OnError func(*Context, error)
	// Transport selects the network backend. Nil uses transport.Standard.
	Transport transport.Transport
}

type App struct {
	cfg         Config
	router      *router
	mu          sync.RWMutex
	middleware  []Middleware
	server      *fasthttp.Server
	transport   transport.Transport
	frozen      bool
	serving     bool
	contextPool sync.Pool
}

// New constructs an App. Invalid static configuration is a programmer error;
// use NewWithConfig when configuration is assembled dynamically.
func New(config ...Config) *App {
	if len(config) > 1 {
		panic("httpx: New accepts at most one Config")
	}
	provided := Config{}
	if len(config) > 0 {
		provided = config[0]
	}
	app, err := NewWithConfig(provided)
	if err != nil {
		panic(err)
	}
	return app
}

// NewWithConfig validates and constructs an App without panicking.
func NewWithConfig(provided Config) (*App, error) {
	provided.Name = strings.TrimSpace(provided.Name)
	if provided.Name == "" {
		provided.Name = "aisearchkit"
	}
	provided.Logger = logging.DefaultIfNil(provided.Logger)
	if provided.Server == nil {
		provided.Server = &fasthttp.Server{}
	}
	if provided.Transport == nil {
		provided.Transport = transport.Standard{}
	}
	if strings.TrimSpace(provided.Transport.Name()) == "" {
		return nil, errors.New("httpx: transport name is required")
	}
	cfg := provided
	app := &App{cfg: cfg, router: newRouter(), transport: cfg.Transport}
	app.contextPool.New = func() any { return &Context{} }
	return app, nil
}

func (a *App) Use(m ...Middleware) *App {
	if err := a.AddMiddleware(m...); err != nil {
		panic(err)
	}
	return a
}

// AddMiddleware registers middleware and returns an error if the handler has
// already been initialized. Use is the fluent, panic-on-programmer-error form.
func (a *App) AddMiddleware(m ...Middleware) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.frozen {
		return errors.New("httpx: middleware cannot be changed after handler initialization")
	}
	for _, item := range m {
		if item != nil {
			a.middleware = append(a.middleware, item)
		}
	}
	return nil
}

func (a *App) Handle(method, path string, h Handler) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.frozen {
		return errors.New("httpx: routes cannot be changed after handler initialization")
	}
	return a.router.add(strings.ToUpper(method), path, h)
}
func (a *App) GET(path string, h Handler) *App    { a.mustHandle("GET", path, h); return a }
func (a *App) POST(path string, h Handler) *App   { a.mustHandle("POST", path, h); return a }
func (a *App) PUT(path string, h Handler) *App    { a.mustHandle("PUT", path, h); return a }
func (a *App) PATCH(path string, h Handler) *App  { a.mustHandle("PATCH", path, h); return a }
func (a *App) DELETE(path string, h Handler) *App { a.mustHandle("DELETE", path, h); return a }
func (a *App) mustHandle(method, path string, h Handler) {
	if err := a.Handle(method, path, h); err != nil {
		panic(err)
	}
}

func (a *App) Handler() fasthttp.RequestHandler {
	a.mu.Lock()
	a.frozen = true
	chain := append([]Middleware(nil), a.middleware...)
	a.mu.Unlock()
	var dispatch Handler = func(c *Context) error {
		h, params := a.router.match(methodKey(c.Request.Method()), c.Request.Path())
		if h == nil {
			return c.String(fasthttp.StatusNotFound, "Not Found")
		}
		c.params = params
		return h(c)
	}
	for i := len(chain) - 1; i >= 0; i-- {
		dispatch = chain[i](dispatch)
	}
	return func(req *fasthttp.RequestCtx) {
		c := a.contextPool.Get().(*Context)
		c.Request = req
		c.params = routeParams{}
		c.ctx = nil
		c.logger = a.cfg.Logger
		defer func() { c.Request = nil; c.params = routeParams{}; c.ctx = nil; c.logger = nil; a.contextPool.Put(c) }()
		if err := dispatch(c); err != nil {
			if a.cfg.OnError != nil {
				a.cfg.OnError(c, err)
				return
			}
			a.cfg.Logger.ErrorContext(c.Context(), "request failed", "method", string(req.Method()), "path", string(req.Path()), "request_id", c.UserValue("request_id"), "error", err)
			if !req.Response.IsBodyStream() {
				req.Error("Internal Server Error", fasthttp.StatusInternalServerError)
			}
		}
	}
}

func (a *App) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("httpx: listen on %q: %w", addr, err)
	}
	return a.Serve(ln)
}
func (a *App) Serve(ln net.Listener) error {
	if ln == nil {
		return errors.New("httpx: listener is nil")
	}
	handler := a.Handler()
	a.mu.Lock()
	if a.serving {
		a.mu.Unlock()
		return errors.New("httpx: server already serving")
	}
	s := a.cfg.Server
	s.Handler = handler
	a.server = s
	a.serving = true
	t := a.transport
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.serving = false
		a.mu.Unlock()
	}()
	if err := t.Serve(s, ln); err != nil {
		return fmt.Errorf("httpx: serve with %s transport: %w", t.Name(), err)
	}
	return nil
}
func (a *App) Shutdown() error {
	return a.ShutdownWithContext(context.Background())
}
func (a *App) ShutdownWithContext(ctx context.Context) error {
	a.mu.RLock()
	server, t := a.server, a.transport
	a.mu.RUnlock()
	if server == nil {
		return nil
	}
	if err := t.Shutdown(ctx, server); err != nil {
		return fmt.Errorf("httpx: shutdown %s transport: %w", t.Name(), err)
	}
	return nil
}
func (a *App) String() string { return fmt.Sprintf("%s (fasthttp/%s)", a.cfg.Name, a.transport.Name()) }

func Recovery(loggers ...*slog.Logger) Middleware {
	var configured *slog.Logger
	if len(loggers) > 0 {
		configured = loggers[0]
	}
	return func(next Handler) Handler {
		return func(c *Context) (err error) {
			defer func() {
				if recovered := recover(); recovered != nil {
					logger := configured
					if logger == nil {
						logger = c.Logger()
					}
					logger.ErrorContext(c.Context(), "http handler panic", "panic", recovered)
					c.Request.SetStatusCode(fasthttp.StatusInternalServerError)
					c.Request.SetBodyString("Internal Server Error")
					err = nil
				}
			}()
			return next(c)
		}
	}
}

func RequestID() Middleware {
	return func(next Handler) Handler {
		return func(c *Context) error {
			id := c.Header("X-Request-ID")
			valid := id != "" && len(id) <= 128
			for i := 0; valid && i < len(id); i++ {
				if id[i] < 0x21 || id[i] > 0x7e {
					valid = false
				}
			}
			if !valid {
				var err error
				id, err = newRequestID()
				if err != nil {
					return fmt.Errorf("httpx: generate request ID: %w", err)
				}
			}
			c.SetHeader("X-Request-ID", id)
			c.SetUserValue("request_id", id)
			return next(c)
		}
	}
}

func AccessLog(logger *slog.Logger) Middleware {
	return func(next Handler) Handler {
		return func(c *Context) error {
			start := time.Now()
			err := next(c)
			if err != nil && c.Request.Response.StatusCode() < 400 {
				c.Request.SetStatusCode(fasthttp.StatusInternalServerError)
			}
			activeLogger := logger
			if activeLogger == nil {
				activeLogger = c.Logger()
			}
			activeLogger.InfoContext(c.Context(), "http request", "method", string(c.Request.Method()), "path", string(c.Request.Path()), "request_id", c.UserValue("request_id"), "status", c.Request.Response.StatusCode(), "bytes_in", len(c.Request.PostBody()), "bytes_out", len(c.Request.Response.Body()), "duration", time.Since(start), "client_ip", c.ClientIP())
			return err
		}
	}
}

// MiddlewareOptions selects the built-in middleware installed by UseStandardMiddleware.
type MiddlewareOptions struct {
	RequestID             bool
	Recovery              bool
	AccessLog             bool
	SecureHeaders         bool
	ContentSecurityPolicy string
}

// UseStandardMiddleware installs built-ins in a deliberate outer-to-inner order:
// RequestID -> AccessLog -> Recovery -> SecureHeaders -> handler. Recovery is
// inside AccessLog so panics become 500 responses that are included in access logs.
// Application-specific middleware (metrics, tracing, auth) can be added before
// or after this call when a different wrapping order is required.
func (a *App) UseStandardMiddleware(options MiddlewareOptions) *App {
	chain := make([]Middleware, 0, 4)
	if options.RequestID {
		chain = append(chain, RequestID())
	}
	if options.AccessLog {
		chain = append(chain, AccessLog(a.cfg.Logger))
	}
	if options.Recovery {
		chain = append(chain, Recovery(a.cfg.Logger))
	}
	if options.SecureHeaders || options.ContentSecurityPolicy != "" {
		chain = append(chain, SecureHeaders(options.ContentSecurityPolicy))
	}
	return a.Use(chain...)
}

func methodKey(method []byte) string {
	switch {
	case bytes.Equal(method, []byte("GET")):
		return "GET"
	case bytes.Equal(method, []byte("POST")):
		return "POST"
	case bytes.Equal(method, []byte("PUT")):
		return "PUT"
	case bytes.Equal(method, []byte("PATCH")):
		return "PATCH"
	case bytes.Equal(method, []byte("DELETE")):
		return "DELETE"
	case bytes.Equal(method, []byte("HEAD")):
		return "HEAD"
	case bytes.Equal(method, []byte("OPTIONS")):
		return "OPTIONS"
	default:
		return string(method)
	}
}

// SecureHeaders sets conservative browser security headers. Supply a CSP only when the application has one.
func SecureHeaders(contentSecurityPolicy string) Middleware {
	return func(next Handler) Handler {
		return func(c *Context) error {
			c.SetHeader("X-Content-Type-Options", "nosniff")
			c.SetHeader("X-Frame-Options", "DENY")
			c.SetHeader("Referrer-Policy", "strict-origin-when-cross-origin")
			if contentSecurityPolicy != "" {
				c.SetHeader("Content-Security-Policy", contentSecurityPolicy)
			}
			return next(c)
		}
	}
}
