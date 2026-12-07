// Package logging provides a small structured logging facade over log/slog.
package logging

import (
	"context"
	"io"
	"log/slog"
	"os"
)

type Config struct {
	Level     slog.Level
	JSON      bool
	AddSource bool
}

func New(w io.Writer, cfg Config) *slog.Logger {
	if w == nil {
		w = os.Stderr
	}
	opts := &slog.HandlerOptions{Level: cfg.Level, AddSource: cfg.AddSource}
	if cfg.JSON {
		return slog.New(slog.NewJSONHandler(w, opts))
	}
	return slog.New(slog.NewTextHandler(w, opts))
}

type fieldsKey struct{}

func With(ctx context.Context, fields ...any) context.Context {
	return context.WithValue(ctx, fieldsKey{}, append([]any(nil), fields...))
}
func FromContext(ctx context.Context, logger *slog.Logger) *slog.Logger {
	if logger == nil {
		logger = slog.Default()
	}
	fields, _ := ctx.Value(fieldsKey{}).([]any)
	if len(fields) == 0 {
		return logger
	}
	return logger.With(fields...)
}
