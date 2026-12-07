package tracing

import (
	"context"
	"testing"

	"github.com/aisearchkit/framework/httpx"
	"github.com/valyala/fasthttp"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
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

func TestMiddlewareExtractsConfiguredPropagationFields(t *testing.T) {
	propagator := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
	app := httpx.New()
	app.Use(Middleware("test-service", propagator))
	app.GET("/trace", func(c *httpx.Context) error {
		spanContext := trace.SpanContextFromContext(c.Context())
		if !spanContext.IsValid() || spanContext.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
			t.Errorf("trace context was not extracted: %v", spanContext)
		}
		bag := baggage.FromContext(c.Context())
		member := bag.Member("tenant")
		if member.Value() != "acme" {
			t.Errorf("baggage tenant=%q, want acme", member.Value())
		}
		return c.NoContent(204)
	})
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/trace")
	request.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	request.Header.Set("baggage", "tenant=acme")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(request, nil, nil)
	app.Handler()(ctx)
	if ctx.Response.StatusCode() != 204 {
		t.Fatalf("status=%d", ctx.Response.StatusCode())
	}
}
