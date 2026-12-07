package auth

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aisearchkit/framework/httpx"
	"github.com/valyala/fasthttp"
)

func TestPasswordHashAndVerification(t *testing.T) {
	hash, err := HashPassword("correct-password")
	if err != nil {
		t.Fatal(err)
	}
	if !VerifyPassword(hash, "correct-password") {
		t.Fatal("valid password rejected")
	}
	if VerifyPassword(hash, "wrong-password") {
		t.Fatal("invalid password accepted")
	}
	if VerifyPassword("not-a-bcrypt-hash", "anything") {
		t.Fatal("malformed hash accepted")
	}
}

func TestLoginFailureCases(t *testing.T) {
	tokens, err := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewService(nil, tokens, nil); err == nil {
		t.Fatal("expected nil user store error")
	}
	if _, err := NewService(testUsers{}, nil, nil); err == nil {
		t.Fatal("expected nil token manager error")
	}
	hash, err := HashPassword("valid-password")
	if err != nil {
		t.Fatal(err)
	}
	store := &mutableTestUsers{}
	limiter := &mutableDenyLimiter{}
	service, err := NewService(store, tokens, limiter)
	if err != nil {
		t.Fatal(err)
	}
	backendErr := errors.New("database unavailable")
	tests := []struct {
		name     string
		user     User
		storeErr error
		deny     bool
		password string
		want     error
	}{
		{name: "unknown user", storeErr: ErrUserNotFound, password: "wrong", want: ErrInvalidCredentials},
		{name: "disabled user", user: User{ID: "u", PasswordHash: hash, Disabled: true}, password: "valid-password", want: ErrInvalidCredentials},
		{name: "wrong password", user: User{ID: "u", PasswordHash: hash}, password: "wrong", want: ErrInvalidCredentials},
		{name: "backend error", storeErr: backendErr, password: "wrong", want: backendErr},
		{name: "rate limited", user: User{ID: "u", PasswordHash: hash}, deny: true, password: "valid-password", want: ErrLoginRateLimited},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store.user, store.err = tt.user, tt.storeErr
			limiter.deny = tt.deny
			_, err := service.Login(context.Background(), "user", tt.password, "client", time.Minute)
			if !errors.Is(err, tt.want) {
				t.Fatalf("error=%v, want %v", err, tt.want)
			}
			if tt.name == "backend error" && !strings.Contains(err.Error(), "lookup user") {
				t.Fatalf("error not wrapped: %v", err)
			}
		})
	}
}

type mutableTestUsers struct {
	user User
	err  error
}

func (s *mutableTestUsers) FindByUsername(context.Context, string) (User, error) {
	return s.user, s.err
}

type mutableDenyLimiter struct{ deny bool }

func (l *mutableDenyLimiter) Allow(context.Context, string) bool { return !l.deny }

type denyLimiter struct{}

func (denyLimiter) Allow(context.Context, string) bool { return false }

func TestMemoryLimiterWindowAndCanceledContext(t *testing.T) {
	limiter := NewMemoryLoginLimiter(1, time.Minute)
	now := time.Unix(100, 0)
	limiter.now = func() time.Time { return now }
	if !limiter.Allow(context.Background(), "client") || limiter.Allow(context.Background(), "client") {
		t.Fatal("unexpected initial window behavior")
	}
	now = now.Add(time.Minute)
	if !limiter.Allow(context.Background(), "client") {
		t.Fatal("limiter did not reset after window")
	}
	limiter.Reset("client")
	if !limiter.Allow(context.Background(), "client") {
		t.Fatal("Reset did not clear attempts")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if limiter.Allow(ctx, "other") {
		t.Fatal("canceled context should be denied")
	}
	defaults := NewMemoryLoginLimiter(0, 0)
	if defaults.limit != 5 || defaults.window != time.Minute {
		t.Fatalf("defaults: limit=%d window=%s", defaults.limit, defaults.window)
	}
}

func TestAuthMiddlewareRejectsInvalidRequests(t *testing.T) {
	manager, err := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "issuer")
	if err != nil {
		t.Fatal(err)
	}
	valid, err := manager.Issue(Claims{Subject: "user", Roles: []string{"reader"}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	policy := NewPolicy()
	policy.Grant("reader", "read")
	tests := []struct {
		name, authorization string
		bearer              *TokenManager
		useBearer           bool
		policy              *Policy
		want                int
	}{
		{name: "missing header", want: 401, bearer: manager, policy: policy},
		{name: "malformed scheme", authorization: "Basic abc", want: 401, bearer: manager, policy: policy},
		{name: "invalid token", authorization: "Bearer invalid", want: 401, bearer: manager, policy: policy},
		{name: "nil token manager", authorization: "Bearer x", useBearer: true, want: 500, policy: policy},
		{name: "missing claims", want: 401, policy: policy},
		{name: "nil policy", authorization: "Bearer " + valid, want: 403, bearer: manager},
		{name: "denied permission", authorization: "Bearer " + valid, want: 403, bearer: manager, policy: NewPolicy()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := httpx.New()
			if tt.useBearer || tt.bearer != nil {
				app.Use(Bearer(tt.bearer))
			}
			app.Use(RequirePermission(tt.policy, "read"))
			app.GET("/", func(c *httpx.Context) error { return c.NoContent(204) })
			req := fasthttp.AcquireRequest()
			defer fasthttp.ReleaseRequest(req)
			req.SetRequestURI("/")
			if tt.authorization != "" {
				req.Header.Set("Authorization", tt.authorization)
			}
			ctx := &fasthttp.RequestCtx{}
			ctx.Init(req, nil, nil)
			app.Handler()(ctx)
			if got := ctx.Response.StatusCode(); got != tt.want {
				t.Fatalf("status=%d want=%d", got, tt.want)
			}
		})
	}
}

func TestClaimsFrom(t *testing.T) {
	app := httpx.New()
	app.GET("/", func(c *httpx.Context) error {
		if _, err := ClaimsFrom(c); err == nil {
			t.Fatal("expected missing claims error")
		}
		c.SetUserValue(ClaimsContextKey, Claims{Subject: "u"})
		claims, err := ClaimsFrom(c)
		if err != nil || claims.Subject != "u" {
			t.Fatalf("claims=%+v err=%v", claims, err)
		}
		return c.NoContent(204)
	})
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)
	req.SetRequestURI("/")
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(req, nil, nil)
	app.Handler()(ctx)
	if ctx.Response.StatusCode() != 204 {
		t.Fatalf("status=%d", ctx.Response.StatusCode())
	}
}
