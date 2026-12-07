package auth

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var ErrInvalidCredentials = errors.New("auth: invalid credentials")
var ErrUserNotFound = errors.New("auth: user not found")
var ErrLoginRateLimited = errors.New("auth: too many login attempts")

type User struct {
	ID           string
	Username     string
	PasswordHash string
	Roles        []string
	Disabled     bool
}
type UserStore interface {
	FindByUsername(context.Context, string) (User, error)
}
type LoginLimiter interface {
	Allow(context.Context, string) bool
}

type Service struct {
	users     UserStore
	tokens    *TokenManager
	limiter   LoginLimiter
	dummyHash string
}

func NewService(users UserStore, tokens *TokenManager, limiter LoginLimiter) (*Service, error) {
	if users == nil || tokens == nil {
		return nil, errors.New("auth: user store and token manager are required")
	}
	dummy, err := HashPassword("aisearchkit-invalid-password-timing-only")
	if err != nil {
		return nil, err
	}
	return &Service{users: users, tokens: tokens, limiter: limiter, dummyHash: dummy}, nil
}
func (s *Service) Login(ctx context.Context, username, password, remoteKey string, ttl time.Duration) (string, error) {
	if s.limiter != nil && !s.limiter.Allow(ctx, remoteKey) {
		return "", ErrLoginRateLimited
	}
	user, err := s.users.FindByUsername(ctx, username)
	if errors.Is(err, ErrUserNotFound) {
		_ = VerifyPassword(s.dummyHash, password)
		return "", ErrInvalidCredentials
	}
	if err != nil {
		return "", fmt.Errorf("auth: lookup user: %w", err)
	}
	if user.Disabled || !VerifyPassword(user.PasswordHash, password) {
		return "", ErrInvalidCredentials
	}
	token, err := s.tokens.Issue(Claims{Subject: user.ID, Roles: append([]string(nil), user.Roles...)}, ttl)
	if err != nil {
		return "", err
	}
	if resetter, ok := s.limiter.(interface{ Reset(string) }); ok {
		resetter.Reset(remoteKey)
	}
	return token, nil
}

// MemoryLoginLimiter is a bounded fixed-window limiter suitable for a single process.
type MemoryLoginLimiter struct {
	mu       sync.Mutex
	attempts map[string]attemptWindow
	limit    int
	window   time.Duration
	now      func() time.Time
}
type attemptWindow struct {
	start time.Time
	count int
}

func NewMemoryLoginLimiter(limit int, window time.Duration) *MemoryLoginLimiter {
	if limit < 1 {
		limit = 5
	}
	if window <= 0 {
		window = time.Minute
	}
	return &MemoryLoginLimiter{attempts: make(map[string]attemptWindow), limit: limit, window: window, now: time.Now}
}
func (l *MemoryLoginLimiter) Allow(ctx context.Context, key string) bool {
	if ctx.Err() != nil {
		return false
	}
	if key == "" {
		key = "unknown"
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	entry, exists := l.attempts[key]
	if !exists && len(l.attempts) >= 4096 {
		for k, v := range l.attempts {
			if now.Sub(v.start) >= l.window {
				delete(l.attempts, k)
			}
		}
		if len(l.attempts) >= 4096 {
			return false
		}
	}
	if entry.start.IsZero() || now.Sub(entry.start) >= l.window {
		entry = attemptWindow{start: now}
	}
	if entry.count >= l.limit {
		l.attempts[key] = entry
		return false
	}
	entry.count++
	l.attempts[key] = entry
	return true
}

func (l *MemoryLoginLimiter) Reset(key string) { l.mu.Lock(); delete(l.attempts, key); l.mu.Unlock() }
