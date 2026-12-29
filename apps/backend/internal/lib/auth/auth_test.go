package auth

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

var secret = strings.Repeat("s", 32)

func TestLocalIssuerRefusesProduction(t *testing.T) {
	_, err := NewLocal("production", secret, time.Now)
	require.Error(t, err)
	_, err = NewLocal("local", "short", time.Now)
	require.Error(t, err)
}

func TestLocalTokens(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	l, err := NewLocal("test", secret, func() time.Time { return now })
	require.NoError(t, err)
	tok, err := l.Issue("u1", "org1", []string{ScopeRead}, time.Minute)
	require.NoError(t, err)
	s, err := l.Verify(context.Background(), tok)
	require.NoError(t, err)
	require.Equal(t, "u1", s.UserID)
	require.Equal(t, "org1", s.OrgID)

	other, err := NewLocal("test", strings.Repeat("x", 32), func() time.Time { return now })
	require.NoError(t, err)
	forged, err := other.Issue("u1", "org2", nil, time.Minute)
	require.NoError(t, err)
	unsigned, err := jwt.NewWithClaims(jwt.SigningMethodNone, localClaims{OrgID: "org2"}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	require.NoError(t, err)
	for _, bad := range []string{"", "junk", forged, unsigned, tok + "x"} {
		_, err = l.Verify(context.Background(), bad)
		require.ErrorIs(t, err, ErrInvalid)
	}
	now = now.Add(2 * time.Minute)
	_, err = l.Verify(context.Background(), tok)
	require.ErrorIs(t, err, ErrInvalid, "expired")
}

func TestScopes(t *testing.T) {
	admin, op := &Identity{Scopes: []string{ScopeAdmin}}, &Identity{Scopes: []string{ScopeOperator}}
	require.True(t, admin.Has(ScopeRead) && admin.Has(ScopeWrite) && admin.Has(ScopeAdmin))
	require.False(t, admin.Has(ScopeOperator))
	require.True(t, op.Has(ScopeOperator))
	require.False(t, op.Has(ScopeRead))
	require.False(t, (&Identity{Scopes: []string{ScopeRead}}).Has(ScopeWrite))
}

func TestAPIKeys(t *testing.T) {
	key, prefix, hash := NewAPIKey()
	got, ok := APIKeyPrefix(key)
	require.True(t, ok)
	require.Equal(t, prefix, got)
	require.True(t, SameHash(hash, HashAPIKey(key)))
	require.False(t, SameHash(hash, HashAPIKey(key+"x")))
	_, ok = APIKeyPrefix("eyJhbGciOi")
	require.False(t, ok)
}
