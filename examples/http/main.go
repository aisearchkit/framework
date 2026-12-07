package main

import (
	"log"
	"log/slog"

	"github.com/aisearchkit/framework/httpx"
	"github.com/aisearchkit/framework/logging"
	"github.com/aisearchkit/framework/metrics"
)

func main() {
	logger := logging.New(nil, logging.Config{JSON: true, Level: slog.LevelInfo})
	registry := metrics.NewRegistry()
	app := httpx.New(httpx.Config{Logger: logger})
	app.Use(httpx.RequestID(), httpx.SecureHeaders(""), httpx.AccessLog(logger), metrics.Middleware(registry), httpx.Recovery(logger))
	app.GET("/health", func(c *httpx.Context) error { return c.JSON(200, map[string]string{"status": "ok"}) })
	app.GET("/metrics", metrics.Endpoint(registry))
	app.GET("/hello/:name", func(c *httpx.Context) error { return c.JSON(200, map[string]string{"hello": c.Param("name")}) })
	logger.Info("starting server", "addr", ":8080")
	if err := app.ListenAndServe(":8080"); err != nil {
		log.Fatal(err)
	}
}
