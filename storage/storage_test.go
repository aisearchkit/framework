package storage

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryStoreCopiesAndExpires(t *testing.T) {
	s := NewMemory()
	ctx := context.Background()
	input := []byte("value")
	if err := s.Set(ctx, "k", input, time.Millisecond*10); err != nil {
		t.Fatal(err)
	}
	input[0] = 'X'
	got, err := s.Get(ctx, "k")
	if err != nil || string(got) != "value" {
		t.Fatalf("got=%q err=%v", got, err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := s.Get(ctx, "k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err=%v", err)
	}
}
func TestFileStore(t *testing.T) {
	s, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = s.Set(ctx, "key", []byte("data"), time.Minute); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get(ctx, "key")
	if err != nil || string(got) != "data" {
		t.Fatalf("got=%q err=%v", got, err)
	}
	if err = s.Delete(ctx, "key"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Get(ctx, "key"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err=%v", err)
	}
}

func TestFileStorePurgeExpired(t *testing.T) {
	s, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := s.Set(ctx, "expired", []byte("x"), time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(ctx, "live", []byte("y"), time.Hour); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	removed, err := s.PurgeExpired(ctx)
	if err != nil || removed != 1 {
		t.Fatalf("removed=%d err=%v", removed, err)
	}
	if _, err := s.Get(ctx, "live"); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryPurgeExpired(t *testing.T) {
	s := NewMemory()
	ctx := context.Background()
	_ = s.Set(ctx, "old", []byte("x"), time.Millisecond)
	_ = s.Set(ctx, "new", []byte("y"), time.Hour)
	time.Sleep(5 * time.Millisecond)
	removed, err := s.PurgeExpired(ctx)
	if err != nil || removed != 1 {
		t.Fatalf("removed=%d err=%v", removed, err)
	}
}
