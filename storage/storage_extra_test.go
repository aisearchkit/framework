package storage

import (
	"context"
	"errors"
	"testing"
)

func TestMemoryDeleteAndCanceledContext(t *testing.T) {
	store := NewMemory()
	ctx := context.Background()
	if err := store.Set(ctx, "key", []byte("value"), 0); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, "key"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, "key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.Set(canceled, "other", []byte("value"), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("Set error=%v", err)
	}
	if _, err := store.Get(canceled, "key"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get error=%v", err)
	}
	if err := store.Delete(canceled, "key"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Delete error=%v", err)
	}
}

func TestFileStoreDeleteMissingAndCanceledContext(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(context.Background(), "missing"); err != nil {
		t.Fatalf("deleting a missing key should be idempotent: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := store.Set(ctx, "key", nil, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("Set error=%v", err)
	}
	if _, err := store.Get(ctx, "key"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get error=%v", err)
	}
	if err := store.Delete(ctx, "key"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Delete error=%v", err)
	}
	if _, err := store.PurgeExpired(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("PurgeExpired error=%v", err)
	}
}
