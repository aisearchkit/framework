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

func New(config ...Config) *App {
	cfg := Config{Name: "aisearchkit", Logger: slog.Default(), Server: &fasthttp.Server{}, Transport: transport.Standard{}}
	if len(config) > 0 {
		provided := config[0]
		if provided.Name != "" {
			cfg.Name = provided.Name
		}
		if provided.Logger != nil {
			cfg.Logger = provided.Logger
		}
		if provided.Server != nil {
			cfg.Server = provided.Server
		}
		cfg.OnError = provided.OnError
		if provided.Transport != nil {
			cfg.Transport = provided.Transport
		}
	}
	app := &App{cfg: cfg, router: newRouter(), transport: cfg.Transport}
	app.contextPool.New = func() any { return &Context{} }
	return app
}

func (a *App) Use(m ...Middleware) *App {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.frozen {
		panic("httpx: middleware cannot be changed after handler initialization")
	}
	for _, item := range m {
		if item != nil {
			a.middleware = append(a.middleware, item)
		}
	}
	return a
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
		c.params = nil
		c.ctx = nil
		defer func() { c.Request = nil; c.params = nil; c.ctx = nil; a.contextPool.Put(c) }()
		if err := dispatch(c); err != nil {
			if a.cfg.OnError != nil {
				a.cfg.OnError(c, err)
				return
			}
			a.cfg.Logger.Error("request failed", "method", string(req.Method()), "path", string(req.Path()), "error", err)
			if !req.Response.IsBodyStream() {
				req.Error("Internal Server Error", fasthttp.StatusInternalServerError)
			}
		}
	}
}

func (a *App) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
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
	return t.Serve(s, ln)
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
	return t.Shutdown(ctx, server)
}
func (a *App) String() string { return fmt.Sprintf("%s (fasthttp/%s)", a.cfg.Name, a.transport.Name()) }

func Recovery(loggers ...*slog.Logger) Middleware {
	logger := slog.Default()
	if len(loggers) > 0 && loggers[0] != nil {
		logger = loggers[0]
	}
	return func(next Handler) Handler {
		return func(c *Context) (err error) {
			defer func() {
				if recovered := recover(); recovered != nil {
					logger.Error("http handler panic", "panic", recovered)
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
	if logger == nil {
		logger = slog.Default()
	}
	return func(next Handler) Handler {
		return func(c *Context) error {
			start := time.Now()
			err := next(c)
			if err != nil && c.Request.Response.StatusCode() < 400 {
				c.Request.SetStatusCode(fasthttp.StatusInternalServerError)
			}
			logger.Info("http request", "method", string(c.Request.Method()), "path", string(c.Request.Path()), "request_id", c.UserValue("request_id"), "status", c.Request.Response.StatusCode(), "bytes_in", len(c.Request.PostBody()), "bytes_out", len(c.Request.Response.Body()), "duration", time.Since(start), "client_ip", c.ClientIP())
			return err
		}
	}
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
