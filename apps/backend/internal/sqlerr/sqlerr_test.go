package sqlerr

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"vectordb/internal/errs"
)

func TestOutagesAreNotAnswers(t *testing.T) {
	pg := func(code string) error { return fmt.Errorf("query: %w", &pgconn.PgError{Code: code, Detail: "secret"}) }
	for _, c := range []struct {
		name   string
		err    error
		status int
		down   bool
	}{
		{"shutting down", pg("57P01"), 503, true},
		{"crashed", pg("57P02"), 503, true},
		{"starting", pg("57P03"), 503, true},
		{"too many connections", pg("53300"), 503, true},
		{"connection failure", pg("08006"), 503, true},
		{"network", errors.New("refused"), 503, true},
		{"timeout", context.DeadlineExceeded, 503, true},
		{"no row", pgx.ErrNoRows, 404, false},
		{"unique", pg("23505"), 409, false},
		{"check", pg("23514"), 400, false},
		{"permission denied", pg("42501"), 500, false},
	} {
		var api *errs.HTTPError
		require.ErrorAs(t, Convert(c.err, "Thing"), &api, c.name)
		require.Equal(t, c.status, api.Status, c.name)
		require.NotContains(t, api.Message, "secret")
		require.Equal(t, c.down, Unreachable(c.err), c.name)
	}
	require.False(t, Unreachable(nil))
	require.False(t, Unreachable(context.Canceled))
}
