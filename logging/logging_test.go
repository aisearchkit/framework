package logging

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

func TestContextFields(t *testing.T) {
	var output bytes.Buffer
	logger := New(&output, Config{JSON: true, Level: slog.LevelInfo})
	ctx := With(context.Background(), "request_id", "r1")
	FromContext(ctx, logger).Info("test")
	if !strings.Contains(output.String(), "r1") {
		t.Fatalf("output=%s", output.String())
	}
}
