package storage

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// FileStore is a minimal atomic file-backed KV store. It intentionally has no indexing or compaction engine.
type FileStore struct{ dir string }

func NewFileStore(dir string) (*FileStore, error) {
	if dir == "" {
		return nil, errors.New("storage: directory is required")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return &FileStore{dir: dir}, nil
}
func (f *FileStore) path(key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(f.dir, hex.EncodeToString(sum[:]))
}
func (f *FileStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == "" {
		return nil, errors.New("storage: empty key")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(f.path(key))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if len(data) < 8 {
		return nil, errors.New("storage: corrupt file record")
	}
	expiry := int64(binary.BigEndian.Uint64(data[:8]))
	if expiry > 0 && time.Now().UnixNano() >= expiry {
		_ = os.Remove(f.path(key))
		return nil, ErrNotFound
	}
	return append([]byte(nil), data[8:]...), nil
}
func (f *FileStore) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if key == "" {
		return errors.New("storage: empty key")
	}
	data := make([]byte, 8+len(value))
	if ttl > 0 {
		binary.BigEndian.PutUint64(data[:8], uint64(time.Now().Add(ttl).UnixNano()))
	}
	copy(data[8:], value)
	file, err := os.CreateTemp(f.dir, ".tmp-")
	if err != nil {
		return err
	}
	name := file.Name()
	defer os.Remove(name)
	if _, err = file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = os.Rename(name, f.path(key)); err != nil {
		return err
	}
	return nil
}
func (f *FileStore) Delete(ctx context.Context, key string) error {
	if key == "" {
		return errors.New("storage: empty key")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := os.Remove(f.path(key))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// PurgeExpired scans the store and removes expired records. Schedule this explicitly for cold keys.
func (f *FileStore) PurgeExpired(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	entries, err := os.ReadDir(f.dir)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return removed, err
		}
		path := filepath.Join(f.dir, entry.Name())
		if entry.IsDir() {
			continue
		}
		if strings.HasPrefix(entry.Name(), ".tmp-") {
			info, infoErr := entry.Info()
			if infoErr != nil {
				return removed, infoErr
			}
			if time.Since(info.ModTime()) > time.Hour {
				if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
					return removed, err
				}
				removed++
			}
			continue
		}
		if len(entry.Name()) != 64 {
			continue
		}
		file, err := os.Open(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return removed, err
		}
		var header [8]byte
		_, readErr := io.ReadFull(file, header[:])
		_ = file.Close()
		if readErr != nil {
			return removed, readErr
		}
		expiry := int64(binary.BigEndian.Uint64(header[:]))
		if expiry > 0 && time.Now().UnixNano() >= expiry {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return removed, err
			}
			removed++
		}
	}
	return removed, nil
}
