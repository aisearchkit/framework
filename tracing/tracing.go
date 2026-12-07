// Package tracing integrates fasthttp requests with OpenTelemetry.
package tracing

import (
	"strconv"

	"github.com/aisearchkit/framework/httpx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
)

func Middleware(service string, propagators ...propagation.TextMapPropagator) httpx.Middleware {
	if service == "" {
		service = "aisearchkit"
	}
	propagator := otel.GetTextMapPropagator()
	if len(propagators) > 0 && propagators[0] != nil {
		propagator = propagators[0]
	}
	return func(next httpx.Handler) httpx.Handler {
		return func(c *httpx.Context) error {
			ctx := propagator.Extract(c.Context(), requestCarrier{ctx: c})
			ctx, span := otel.Tracer("github.com/aisearchkit/framework").Start(ctx, service+" "+string(c.Request.Method()))
			defer span.End()
			c.SetContext(ctx)
			span.SetAttributes(attribute.String("http.request.method", string(c.Request.Method())), attribute.String("url.path", string(c.Request.Path())), attribute.String("server.address", string(c.Request.Host())))
			err := next(c)
			status := c.Request.Response.StatusCode()
			span.SetAttributes(attribute.Int("http.response.status_code", status))
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			} else if status >= 500 {
				span.SetStatus(codes.Error, strconv.Itoa(status))
			}
			return err
		}
	}
}

// requestCarrier exposes the complete fasthttp request header set to OpenTelemetry
// propagators, including baggage and custom propagation fields.
type requestCarrier struct{ ctx *httpx.Context }

func (r requestCarrier) Get(key string) string { return r.ctx.Header(key) }
func (r requestCarrier) Set(key, value string) { /* inbound request headers are read-only */ }
func (r requestCarrier) Keys() []string {
	keys := make([]string, 0, r.ctx.Request.Request.Header.Len())
	r.ctx.Request.Request.Header.VisitAll(func(key, _ []byte) { keys = append(keys, string(key)) })
	return keys
}
