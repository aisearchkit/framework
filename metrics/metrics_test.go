package metrics

import (
	"strings"
	"testing"

	"github.com/aisearchkit/framework/httpx"
	"github.com/valyala/fasthttp"
)

func TestPrometheusExposition(t *testing.T) {
	r := NewRegistry()
	r.Counter("requests_total").Add(3)
	r.Gauge("workers").Set(2)
	r.Histogram("latency_seconds", .1, 1).Observe(.2)
	var b strings.Builder
	if err := r.WritePrometheus(&b); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"requests_total 3", "workers 2", "latency_seconds_bucket{le=\"1\"} 1", "latency_seconds_count 1"} {
		if !strings.Contains(b.String(), want) {
			t.Fatalf("missing %q in %s", want, b.String())
		}
	}
}

func TestEndpoint(t *testing.T) {
	registry := NewRegistry()
	registry.Counter("jobs_total").Inc()
	app := httpx.New()
	app.GET("/metrics", Endpoint(registry))
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/metrics")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(request, nil, nil)
	app.Handler()(ctx)
	if ctx.Response.StatusCode() != 200 || !strings.Contains(string(ctx.Response.Body()), "jobs_total 1") {
		t.Fatalf("response=%d %s", ctx.Response.StatusCode(), ctx.Response.Body())
	}
}
