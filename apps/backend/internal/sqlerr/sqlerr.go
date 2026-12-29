// Package sqlerr converts database errors to API errors without exposing database details.
package sqlerr

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"vectordb/internal/errs"
)

// PostgreSQL error codes.
const (
	uniqueViolation     = "23505"
	foreignKeyViolation = "23503"
	checkViolation      = "23514"
	notNullViolation    = "23502"
)

// Convert returns an API error. what names the entity, for example "Collection".
func Convert(err error, what string) error {
	if err == nil {
		return nil
	}
	var api *errs.HTTPError
	if errors.As(err, &api) {
		return err
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return errs.NotFound(what)
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && !outage(pg) {
		switch pg.Code {
		case uniqueViolation:
			return errs.Conflict(what + " already exists").WithCause(err)
		case foreignKeyViolation, checkViolation, notNullViolation:
			return errs.BadRequest(what + " is not valid").WithCause(err)
		}
		return errs.Internal().WithCause(err)
	}
	if errors.Is(err, context.Canceled) {
		return err
	}
	// Anything else means that the database could not be reached or did not answer in time.
	return errs.Unavailable("The database is not available").WithCause(err)
}

// outage reports errors that PostgreSQL sends while it cannot work: it is starting or stopping (57P0x), has no
// free connection (53300), or lost the connection (class 08).
func outage(e *pgconn.PgError) bool {
	return strings.HasPrefix(e.Code, "57P0") || strings.HasPrefix(e.Code, "08") || e.Code == "53300"
}

// Unreachable reports whether err means that the database is down, as opposed to a definite answer.
func Unreachable(err error) bool {
	if err == nil || errors.Is(err, pgx.ErrNoRows) || errors.Is(err, context.Canceled) {
		return false
	}
	var pg *pgconn.PgError
	return !errors.As(err, &pg) || outage(pg)
}
