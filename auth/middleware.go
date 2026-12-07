package auth

import (
	"errors"
	"strings"

	"github.com/aisearchkit/framework/httpx"
)

const ClaimsContextKey = "auth.claims"

func Bearer(tokens *TokenManager) httpx.Middleware {
	return func(next httpx.Handler) httpx.Handler {
		return func(c *httpx.Context) error {
			parts := strings.Fields(c.Header("Authorization"))
			if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
				return c.JSON(401, map[string]string{"error": "unauthorized"})
			}
			if tokens == nil {
				return c.JSON(500, map[string]string{"error": "authentication_unavailable"})
			}
			claims, err := tokens.Verify(parts[1])
			if err != nil {
				return c.JSON(401, map[string]string{"error": "invalid_token"})
			}
			c.SetUserValue(ClaimsContextKey, claims)
			return next(c)
		}
	}
}

func RequirePermission(policy *Policy, permission string) httpx.Middleware {
	return func(next httpx.Handler) httpx.Handler {
		return func(c *httpx.Context) error {
			value := c.UserValue(ClaimsContextKey)
			claims, ok := value.(Claims)
			if !ok {
				return c.JSON(401, map[string]string{"error": "unauthorized"})
			}
			if policy == nil || !policy.Allows(claims.Roles, permission) {
				return c.JSON(403, map[string]string{"error": "forbidden"})
			}
			return next(c)
		}
	}
}

func ClaimsFrom(c *httpx.Context) (Claims, error) {
	claims, ok := c.UserValue(ClaimsContextKey).(Claims)
	if !ok {
		return Claims{}, errors.New("auth: claims not found in request context")
	}
	return claims, nil
}
