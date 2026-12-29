// Package auth verifies tokens and API keys. It answers who is calling; which tenant that is comes from the
// database.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/clerk/clerk-sdk-go/v2"
	"github.com/clerk/clerk-sdk-go/v2/jwks"
	clerkjwt "github.com/clerk/clerk-sdk-go/v2/jwt"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"vectordb/internal/config"
)

// Scopes.
const (
	ScopeRead     = "read"
	ScopeWrite    = "write"
	ScopeAdmin    = "admin"
	ScopeOperator = "operator" // runs the cluster; never given to a customer
)

// ErrInvalid means that the credentials are not acceptable. It never says why.
var ErrInvalid = errors.New("invalid credentials")

// Identity is a verified caller.
type Identity struct {
	TenantID       uuid.UUID
	UserID         string
	Scopes         []string
	RequestsPerSec int
	MaxConcurrency int
	ExpiresAt      time.Time // zero if the credentials do not expire
}

// Has reports whether the caller holds a scope. Admin includes write, and write includes read. Operator
// stands alone.
func (i *Identity) Has(scope string) bool {
	switch scope {
	case ScopeRead:
		return i.any(ScopeRead, ScopeWrite, ScopeAdmin)
	case ScopeWrite:
		return i.any(ScopeWrite, ScopeAdmin)
	}
	return i.any(scope)
}

func (i *Identity) any(scopes ...string) bool {
	return slices.ContainsFunc(scopes, func(s string) bool { return slices.Contains(i.Scopes, s) })
}

type contextKey struct{}

// WithIdentity stores the caller in the context.
func WithIdentity(ctx context.Context, id *Identity) context.Context {
	return context.WithValue(ctx, contextKey{}, id)
}

// FromContext returns the caller, or nil.
func FromContext(ctx context.Context) *Identity {
	id, _ := ctx.Value(contextKey{}).(*Identity)
	return id
}

// Subject is what a token proves.
type Subject struct {
	UserID    string
	OrgID     string
	Scopes    []string
	ExpiresAt time.Time
}

// Authenticator verifies a user's token.
type Authenticator interface {
	Verify(ctx context.Context, token string) (*Subject, error)
}

// New returns the configured authenticator.
func New(c *config.Config, now func() time.Time) (Authenticator, error) {
	if c.Auth.Provider == "clerk" {
		cc := &clerk.ClientConfig{}
		cc.Key = clerk.String(c.Auth.ClerkSecretKey)
		return &clerkAuth{jwks: jwks.NewClient(cc)}, nil
	}
	return NewLocal(c.Env, c.Auth.LocalSecret, now)
}

// Local issues and verifies tokens for development and tests.
type Local struct {
	secret []byte
	now    func() time.Time
}

const (
	localIssuer     = "vectordb-local"
	minSecretLength = 32
)

type localClaims struct {
	jwt.RegisteredClaims
	OrgID  string   `json:"org_id"`
	Scopes []string `json:"scopes"`
}

// NewLocal refuses to work in production.
func NewLocal(env, secret string, now func() time.Time) (*Local, error) {
	if env == config.Production {
		return nil, errors.New("auth: the local token issuer must not run in production")
	}
	if len(secret) < minSecretLength {
		return nil, fmt.Errorf("auth: auth.local_secret needs at least %d characters", minSecretLength)
	}
	return &Local{[]byte(secret), now}, nil
}

// Issue signs a token.
func (l *Local) Issue(user, org string, scopes []string, ttl time.Duration) (string, error) {
	now := l.now()
	return jwt.NewWithClaims(jwt.SigningMethodHS256, localClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer: localIssuer, Subject: user, IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		},
		OrgID: org, Scopes: scopes,
	}).SignedString(l.secret)
}

// Verify implements Authenticator.
func (l *Local) Verify(_ context.Context, token string) (*Subject, error) {
	var c localClaims
	_, err := jwt.ParseWithClaims(token, &c, func(*jwt.Token) (any, error) { return l.secret, nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(localIssuer), jwt.WithExpirationRequired(), jwt.WithTimeFunc(l.now))
	if err != nil || c.Subject == "" || c.OrgID == "" {
		return nil, ErrInvalid
	}
	return &Subject{UserID: c.Subject, OrgID: c.OrgID, Scopes: c.Scopes, ExpiresAt: c.ExpiresAt.Time}, nil
}

type clerkAuth struct{ jwks *jwks.Client }

// Verify implements Authenticator. The operator scope cannot come from Clerk: operators use API keys.
func (a *clerkAuth) Verify(ctx context.Context, token string) (*Subject, error) {
	claims, err := clerkjwt.Verify(ctx, &clerkjwt.VerifyParams{Token: token, JWKSClient: a.jwks})
	if err != nil || claims.Subject == "" || claims.ActiveOrganizationID == "" {
		return nil, ErrInvalid
	}
	s := &Subject{UserID: claims.Subject, OrgID: claims.ActiveOrganizationID, Scopes: []string{ScopeRead}}
	if claims.HasRole("org:admin") {
		s.Scopes = []string{ScopeAdmin}
	}
	if claims.Expiry != nil {
		s.ExpiresAt = time.Unix(*claims.Expiry, 0)
	}
	return s, nil
}

const keyMark = "vdb_"

// NewAPIKey returns a key, its lookup prefix and the hash to store. The key itself is shown once.
func NewAPIKey() (key, prefix string, hash []byte) {
	b := make([]byte, 6+32)
	_, _ = rand.Read(b) // crypto/rand.Read never fails
	prefix = fmt.Sprintf("%x", b[:6])
	key = keyMark + prefix + "_" + base64.RawURLEncoding.EncodeToString(b[6:])
	return key, prefix, HashAPIKey(key)
}

// HashAPIKey hashes a key. A plain hash is enough: the key has 256 random bits, so it cannot be guessed.
func HashAPIKey(key string) []byte {
	h := sha256.Sum256([]byte(key))
	return h[:]
}

// APIKeyPrefix returns the lookup prefix if token looks like an API key.
func APIKeyPrefix(token string) (string, bool) {
	rest, ok := strings.CutPrefix(token, keyMark)
	if !ok {
		return "", false
	}
	prefix, secret, ok := strings.Cut(rest, "_")
	return prefix, ok && len(prefix) == 12 && len(secret) == 43
}

// SameHash compares hashes in constant time.
func SameHash(a, b []byte) bool { return subtle.ConstantTimeCompare(a, b) == 1 }
