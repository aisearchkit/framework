package auth

import (
	"context"
	"errors"
	"testing"

	"github.com/aisearchkit/framework/httpx"
	"github.com/valyala/fasthttp"
	"time"
)

type testUsers struct {
	user User
	err  error
}

func (s testUsers) FindByUsername(context.Context, string) (User, error) { return s.user, s.err }
func TestTokenRoundTripAndExpiry(t *testing.T) {
	manager, err := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "test")
	if err != nil {
		t.Fatal(err)
	}
	token, err := manager.Issue(Claims{Subject: "u1", Roles: []string{"admin"}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := manager.Verify(token)
	if err != nil {
		t.Fatal(err)
	}
	if claims.Subject != "u1" || len(claims.Roles) != 1 {
		t.Fatalf("claims=%+v", claims)
	}
	if _, err := manager.Verify(token + "x"); err == nil {
		t.Fatal("expected invalid signature")
	}
}
func TestTokenRejectsWeakSecret(t *testing.T) {
	if _, err := NewTokenManager([]byte("short"), ""); err == nil {
		t.Fatal("expected weak secret error")
	}
}
func TestPolicy(t *testing.T) {
	p := NewPolicy()
	p.Grant("admin", "users:write")
	if !p.Allows([]string{"reader", "admin"}, "users:write") {
		t.Fatal("grant not applied")
	}
	p.Revoke("admin", "users:write")
	if p.Allows([]string{"admin"}, "users:write") {
		t.Fatal("revoke not applied")
	}
}
func TestLogin(t *testing.T) {
	hash, err := HashPassword("correct horse battery staple")
	if err != nil {
		t.Fatal(err)
	}
	tokens, _ := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "test")
	service, err := NewService(testUsers{user: User{ID: "42", Username: "alice", PasswordHash: hash, Roles: []string{"admin"}}}, tokens, nil)
	if err != nil {
		t.Fatal(err)
	}
	token, err := service.Login(context.Background(), "alice", "correct horse battery staple", "127.0.0.1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tokens.Verify(token); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Login(context.Background(), "alice", "wrong", "127.0.0.1", time.Minute); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("err=%v", err)
	}
}
func TestLimiter(t *testing.T) {
	l := NewMemoryLoginLimiter(2, time.Minute)
	if !l.Allow(context.Background(), "ip") || !l.Allow(context.Background(), "ip") || l.Allow(context.Background(), "ip") {
		t.Fatal("unexpected limiter behavior")
	}
}

func TestAudienceValidation(t *testing.T) {
	manager, err := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "issuer", "api")
	if err != nil {
		t.Fatal(err)
	}
	token, err := manager.Issue(Claims{Subject: "u"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Verify(token); err != nil {
		t.Fatal(err)
	}
	other, _ := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "issuer", "other")
	if _, err := other.Verify(token); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("err=%v", err)
	}
}

func TestBearerAndPermissionMiddleware(t *testing.T) {
	manager, _ := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "issuer")
	token, err := manager.Issue(Claims{Subject: "user-1", Roles: []string{"admin"}}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	policy := NewPolicy()
	policy.Grant("admin", "reports:read")
	app := httpx.New()
	app.Use(Bearer(manager), RequirePermission(policy, "reports:read"))
	app.GET("/reports", func(c *httpx.Context) error { return c.String(200, "ok") })
	handler := app.Handler()
	request := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(request)
	request.SetRequestURI("/reports")
	request.Header.Set("Authorization", "bEaReR "+token)
	ctx := &fasthttp.RequestCtx{}
	ctx.Init(request, nil, nil)
	handler(ctx)
	if ctx.Response.StatusCode() != 200 || string(ctx.Response.Body()) != "ok" {
		t.Fatalf("status=%d body=%s", ctx.Response.StatusCode(), ctx.Response.Body())
	}
}

func TestExpiredToken(t *testing.T) {
	manager, _ := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "issuer")
	now := time.Unix(1_800_000_000, 0)
	manager.clock = func() time.Time { return now }
	token, err := manager.Issue(Claims{Subject: "u"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if _, err := manager.Verify(token); !errors.Is(err, ErrExpiredToken) {
		t.Fatalf("err=%v", err)
	}
}

func TestShortTTLDoesNotExpireEarly(t *testing.T) {
	manager, _ := NewTokenManager([]byte("0123456789abcdef0123456789abcdef"), "issuer")
	now := time.Unix(1_800_000_000, 900_000_000)
	manager.clock = func() time.Time { return now }
	token, err := manager.Issue(Claims{Subject: "u"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(900 * time.Millisecond)
	if _, err := manager.Verify(token); err != nil {
		t.Fatalf("token expired before requested TTL: %v", err)
	}
	now = now.Add(200 * time.Millisecond)
	if _, err := manager.Verify(token); !errors.Is(err, ErrExpiredToken) {
		t.Fatalf("expected expiry, got %v", err)
	}
}
