package main

import (
	"log"

	"github.com/aisearchkit/framework/httpx"
	"github.com/aisearchkit/framework/metrics"
	"github.com/aisearchkit/framework/runtimecfg"
)

func main() {
	cfg, err := (runtimecfg.Config{
		Runtime: runtimecfg.RuntimeConfig{Name: "example-http"},
		Logging: runtimecfg.LoggingConfig{JSON: true, LevelSet: true},
		HTTP:    runtimecfg.HTTPConfig{Transport: "standard"},
	}).Normalize()
	if err != nil {
		log.Fatal(err)
	}
	logger, err := cfg.NewLogger(nil)
	if err != nil {
		log.Fatal(err)
	}
	server, backend, err := cfg.NewHTTPComponents()
	if err != nil {
		log.Fatal(err)
	}
	registry := metrics.NewRegistry()
	app := httpx.New(httpx.Config{Logger: logger, Server: server, Transport: backend})
	// Metrics wraps recovery so panics are recorded as completed 500 requests.
	app.Use(metrics.Middleware(registry))
	app.UseStandardMiddleware(httpx.MiddlewareOptions{
		RequestID:     true,
		Recovery:      true,
		AccessLog:     true,
		SecureHeaders: true,
	})
	app.GET("/health", func(c *httpx.Context) error { return c.JSON(200, map[string]string{"status": "ok"}) })
	app.GET("/metrics", metrics.Endpoint(registry))
	app.GET("/hello/:name", func(c *httpx.Context) error { return c.JSON(200, map[string]string{"hello": c.Param("name")}) })
	logger.Info("starting server", "addr", ":8080")
	if err := app.ListenAndServe(":8080"); err != nil {
		log.Fatal(err)
	}
}
