package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

var (
	ErrInvalidToken = errors.New("auth: invalid token")
	ErrExpiredToken = errors.New("auth: token expired")
)

const jwtHeader = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9" // {"alg":"HS256","typ":"JWT"}

type Claims struct {
	Subject   string   `json:"sub"`
	Issuer    string   `json:"iss,omitempty"`
	Audience  string   `json:"aud,omitempty"`
	Roles     []string `json:"roles,omitempty"`
	IssuedAt  int64    `json:"iat"`
	ExpiresAt int64    `json:"exp"`
	ID        string   `json:"jti,omitempty"`
}
type TokenManager struct {
	secret   []byte
	issuer   string
	audience string
	clock    func() time.Time
}

func NewTokenManager(secret []byte, issuer string, audience ...string) (*TokenManager, error) {
	if len(secret) < 32 {
		return nil, errors.New("auth: signing secret must be at least 32 bytes")
	}
	manager := &TokenManager{secret: append([]byte(nil), secret...), issuer: issuer, clock: time.Now}
	if len(audience) > 0 {
		manager.audience = audience[0]
	}
	return manager, nil
}
func (m *TokenManager) Issue(claims Claims, ttl time.Duration) (string, error) {
	if claims.Subject == "" {
		return "", errors.New("auth: subject is required")
	}
	if ttl < time.Second {
		return "", errors.New("auth: token TTL must be at least one second")
	}
	now := m.clock().UTC()
	claims.IssuedAt = now.Unix()
	expires := now.Add(ttl)
	claims.ExpiresAt = expires.Unix()
	if expires.Nanosecond() != 0 {
		claims.ExpiresAt++
	} // integer NumericDate: round up, never truncate the requested TTL
	if claims.Issuer == "" {
		claims.Issuer = m.issuer
	}
	if claims.Audience == "" {
		claims.Audience = m.audience
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	input := jwtHeader + "." + base64.RawURLEncoding.EncodeToString(payload)
	return input + "." + m.sign(input), nil
}
func (m *TokenManager) Verify(token string) (Claims, error) {
	var claims Claims
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] != jwtHeader || parts[1] == "" || parts[2] == "" {
		return claims, ErrInvalidToken
	}
	input := parts[0] + "." + parts[1]
	if !hmac.Equal([]byte(m.sign(input)), []byte(parts[2])) {
		return claims, ErrInvalidToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return claims, ErrInvalidToken
	}
	if err = json.Unmarshal(payload, &claims); err != nil {
		return Claims{}, ErrInvalidToken
	}
	now := m.clock().Unix()
	if claims.Subject == "" || claims.IssuedAt == 0 || claims.ExpiresAt == 0 {
		return Claims{}, ErrInvalidToken
	}
	if claims.ExpiresAt <= now {
		return Claims{}, ErrExpiredToken
	}
	if claims.IssuedAt > now+60 {
		return Claims{}, ErrInvalidToken
	}
	if m.issuer != "" && claims.Issuer != m.issuer {
		return Claims{}, ErrInvalidToken
	}
	if m.audience != "" && claims.Audience != m.audience {
		return Claims{}, ErrInvalidToken
	}
	return claims, nil
}
func (m *TokenManager) sign(value string) string {
	mac := hmac.New(sha256.New, m.secret)
	_, _ = mac.Write([]byte(value))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
