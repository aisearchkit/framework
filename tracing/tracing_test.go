package tracing

import (
	"context"
	"testing"

	"github.com/aisearchkit/framework/httpx"
	"github.com/valyala/fasthttp"
)

func TestMiddlewareProvidesRequestContext(t *testing.T) {
	app := httpx.New()
	app.Use(Middleware("test-service"))
	app.GET("/trace", func(c *httpx.Context) error {
		if c.Context() == nil {
			return context.Canceled
		}
		return c.NoContent(204)
	})
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/trace")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(request, nil, nil)
	app.Handler()(ctx)
	if ctx.Response.StatusCode() != 204 {
		t.Fatalf("status=%d", ctx.Response.StatusCode())
	}
}
