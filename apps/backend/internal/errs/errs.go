// Package errs defines the errors that the API returns to clients.
package errs

import "net/http"

// FieldError describes one invalid field.
type FieldError struct {
	Field string `json:"field"`
	Error string `json:"error"`
}

// HTTPError is the body of every error response.
type HTTPError struct {
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Status  int          `json:"status"`
	Errors  []FieldError `json:"errors,omitempty"`
	// Outcome is "unknown" when a write may still take effect.
	Outcome string `json:"outcome,omitempty"`
	// RetryAfter is sent as a header, in seconds.
	RetryAfter int `json:"-"`
	cause      error
}

func (e *HTTPError) Error() string {
	if e.cause != nil {
		return e.Message + ": " + e.cause.Error()
	}
	return e.Message
}

func (e *HTTPError) Unwrap() error { return e.cause }

// StatusCode implements echo.HTTPStatusCoder.
func (e *HTTPError) StatusCode() int { return e.Status }

// WithCause keeps an internal error for the logs. Clients never see it.
func (e *HTTPError) WithCause(err error) *HTTPError {
	c := *e
	c.cause = err
	return &c
}

func newError(status int, code, message string) *HTTPError {
	return &HTTPError{Code: code, Message: message, Status: status}
}

// BadRequest reports input the client must correct.
func BadRequest(message string, fields ...FieldError) *HTTPError {
	e := newError(http.StatusBadRequest, "BAD_REQUEST", message)
	e.Errors = fields
	return e
}

// Unauthorized reports a missing or invalid identity.
func Unauthorized() *HTTPError {
	return newError(http.StatusUnauthorized, "UNAUTHORIZED", "A valid token or API key is required")
}

// Forbidden reports an identity without the needed right.
func Forbidden(message string) *HTTPError {
	return newError(http.StatusForbidden, "FORBIDDEN", message)
}

// NotFound reports a missing entity.
func NotFound(what string) *HTTPError {
	return newError(http.StatusNotFound, "NOT_FOUND", what+" not found")
}

// Conflict reports a clash with existing state.
func Conflict(message string) *HTTPError {
	return newError(http.StatusConflict, "CONFLICT", message)
}

// TooLarge reports a request body over the limit.
func TooLarge() *HTTPError {
	return newError(http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "The request body is too large")
}

// TooManyRequests asks the client to slow down.
func TooManyRequests(message string, retryAfter int) *HTTPError {
	e := newError(http.StatusTooManyRequests, "TOO_MANY_REQUESTS", message)
	e.RetryAfter = max(retryAfter, 1)
	return e
}

// Unavailable reports a dependency that is down.
func Unavailable(message string) *HTTPError {
	return newError(http.StatusServiceUnavailable, "UNAVAILABLE", message)
}

// UnknownOutcome reports a write that may still commit. Repeating it is safe.
func UnknownOutcome() *HTTPError {
	e := newError(http.StatusGatewayTimeout, "TIMEOUT", "The write was not confirmed in time; it is safe to retry")
	e.Outcome = "unknown"
	return e
}

// Internal hides an unexpected error.
func Internal() *HTTPError {
	return newError(http.StatusInternalServerError, "INTERNAL_SERVER_ERROR", "Internal server error")
}
