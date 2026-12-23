package httpx

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/aisearchkit/framework/logging"
	"github.com/valyala/fasthttp"
)

type Context struct {
	Request *fasthttp.RequestCtx
	params  routeParams
	ctx     context.Context
	logger  *slog.Logger
}

func (c *Context) Context() context.Context {
	if c.ctx != nil {
		return c.ctx
	}
	if c.Request != nil {
		return c.Request
	}
	return context.Background()
}
func (c *Context) SetContext(ctx context.Context) { c.ctx = ctx }

// Logger returns the logger injected by the owning App.
func (c *Context) Logger() *slog.Logger { return logging.DefaultIfNil(c.logger) }

// Param returns a named route parameter. The returned string is owned by the caller;
// the router borrows the request path only until the current handler returns.
func (c *Context) Param(name string) string     { return c.params.get(name) }
func (c *Context) Query(name string) string     { return string(c.Request.QueryArgs().Peek(name)) }
func (c *Context) Header(name string) string    { return string(c.Request.Request.Header.Peek(name)) }
func (c *Context) SetHeader(name, value string) { c.Request.Response.Header.Set(name, value) }
func (c *Context) Status(code int)              { c.Request.SetStatusCode(code) }
func (c *Context) String(code int, value string) error {
	c.Request.SetStatusCode(code)
	c.Request.SetContentType("text/plain; charset=utf-8")
	c.Request.SetBodyString(value)
	return nil
}
func (c *Context) JSON(code int, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("httpx: encode JSON: %w", err)
	}
	c.Request.SetStatusCode(code)
	c.Request.SetContentType("application/json; charset=utf-8")
	c.Request.SetBody(body)
	return nil
}
func (c *Context) NoContent(code int) error {
	c.Request.SetStatusCode(code)
	c.Request.Response.ResetBody()
	return nil
}
func (c *Context) Body() []byte                       { return c.Request.PostBody() }
func (c *Context) ClientIP() string                   { return c.Request.RemoteIP().String() }
func (c *Context) UserValue(key string) any           { return c.Request.UserValue(key) }
func (c *Context) SetUserValue(key string, value any) { c.Request.SetUserValue(key, value) }
