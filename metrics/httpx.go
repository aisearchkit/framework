package metrics

import (
	"bytes"
	"time"

	"github.com/aisearchkit/framework/httpx"
)

// Middleware records aggregate request count, duration and in-flight requests without high-cardinality labels.
func Middleware(registry *Registry) httpx.Middleware {
	requests := registry.Counter("http_requests_total")
	inFlight := registry.Gauge("http_requests_in_flight")
	duration := registry.Histogram("http_request_duration_seconds", .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10)
	return func(next httpx.Handler) httpx.Handler {
		return func(c *httpx.Context) error {
			start := time.Now()
			inFlight.Add(1)
			defer inFlight.Add(-1)
			err := next(c)
			requests.Inc()
			duration.Observe(time.Since(start).Seconds())
			return err
		}
	}
}

// Endpoint exposes the registry on a fasthttp-based httpx application.
func Endpoint(registry *Registry) httpx.Handler {
	return func(c *httpx.Context) error {
		var body bytes.Buffer
		if err := registry.WritePrometheus(&body); err != nil {
			return err
		}
		c.SetHeader("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		c.Status(200)
		c.Request.SetBody(body.Bytes())
		return nil
	}
}
