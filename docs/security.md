# Authentication and security

- Passwords are hashed with bcrypt; plaintext passwords must never be persisted or logged.
- `auth.TokenManager` issues and verifies HS256 JWTs (RFC 7519 compact serialization). Use a cryptographically random secret of at least 32 bytes, keep it outside source control, rotate it deliberately, configure an expected audience when possible, and use short access-token lifetimes.
- `auth.Service` delegates user lookup to an application-owned `UserStore`, performs a dummy bcrypt check for unknown users, and supports an injectable login limiter. The in-memory limiter is single-process; use a shared implementation in multi-replica deployments.
- `auth.Policy` provides role-to-permission checks. It is deliberately small; applications should map their domain's authorization model into it.
- `httpx.SecureHeaders` sets conservative browser headers. A Content Security Policy is application-specific and must be supplied deliberately.
- Put login and bearer-token endpoints behind TLS. Do not trust forwarded client IP headers unless a trusted reverse proxy overwrites them.
- Bearer tokens are read from the Authorization header, not cookies, so CSRF protection is not implicitly required. If an application stores credentials in cookies, it must add Secure, HttpOnly, SameSite and CSRF controls.

The framework does not provide user storage, account recovery, MFA enrollment, email verification, or key management. Those are application/security-domain responsibilities and should be integrated through explicit interfaces.
