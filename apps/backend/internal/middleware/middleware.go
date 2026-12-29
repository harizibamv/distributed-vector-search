// Package middleware holds what happens around every request.
package middleware

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"vectordb/internal/errs"
	"vectordb/internal/lib/auth"
	"vectordb/internal/lib/limit"
	"vectordb/internal/lib/telemetry"
)

const (
	requestIDHeader = "X-Request-ID"
	identityKey     = "identity"
)

var safeRequestID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Metrics are the API's own measurements.
type Metrics struct {
	requests *prometheus.CounterVec
	latency  *prometheus.HistogramVec
	degraded prometheus.Gauge
}

// NewMetrics registers the metrics.
func NewMetrics(r prometheus.Registerer) *Metrics {
	m := &Metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "vectordb_http_requests_total", Help: "Requests by route and status.",
		}, []string{"method", "route", "status"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "vectordb_http_request_duration_seconds", Help: "Time to answer a request.",
			Buckets: []float64{.001, .0025, .005, .01, .02, .03, .05, .075, .1, .2, .5, 1, 2.5, 5, 10},
		}, []string{"method", "route"}),
		degraded: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "vectordb_rate_limit_degraded", Help: "1 while limits are enforced without Redis.",
		}),
	}
	r.MustRegister(m.requests, m.latency, m.degraded)
	return m
}

// SetDegraded records whether the limiter works without Redis.
func (m *Metrics) SetDegraded(on bool) {
	m.degraded.Set(0)
	if on {
		m.degraded.Set(1)
	}
}

// Observe gives a request its ID, span, log line and metrics, and turns errors and panics into responses. It
// must be the first middleware.
func Observe(log zerolog.Logger, m *Metrics) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			start := time.Now()
			r := c.Request()
			id := r.Header.Get(requestIDHeader)
			if !safeRequestID.MatchString(id) {
				id = uuid.Must(uuid.NewV7()).String()
			}
			c.Response().Header().Set(requestIDHeader, id)
			route := c.Path()
			if route == "" {
				route = "unmatched"
			}
			ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
			ctx, span := telemetry.Tracer().Start(ctx, r.Method+" "+route, trace.WithSpanKind(trace.SpanKindServer))
			defer span.End()
			c.SetRequest(r.WithContext(ctx))

			err := protect(next, c)
			if err != nil {
				WriteError(c, err)
			}
			status := http.StatusOK
			if res, e := echo.UnwrapResponse(c.Response()); e == nil && res.Status != 0 {
				status = res.Status
			}
			took := time.Since(start)
			span.SetAttributes(attribute.Int("http.response.status_code", status))
			m.requests.WithLabelValues(r.Method, route, strconv.Itoa(status)).Inc()
			m.latency.WithLabelValues(r.Method, route).Observe(took.Seconds())

			e := log.Info()
			switch {
			case status >= http.StatusInternalServerError:
				e = log.Error().Err(err)
			case status >= http.StatusBadRequest:
				e = log.Warn().Str("reason", reason(err))
			}
			// The route is logged, not the URI, because query strings can hold secrets.
			e = e.Str("request_id", id).Str("trace_id", telemetry.TraceID(ctx)).Str("method", r.Method).Str("route", route).
				Int("status", status).Dur("took", took)
			if who, ok := c.Get(identityKey).(*auth.Identity); ok {
				e = e.Stringer("tenant_id", who.TenantID).Str("user_id", who.UserID)
			}
			e.Msg("request")
			return nil
		}
	}
}

// reason names a client error without its details, which can repeat the client's input.
func reason(err error) string {
	var api *errs.HTTPError
	if errors.As(err, &api) {
		return api.Code
	}
	return "HTTP"
}

type panicError struct {
	value any
	stack []byte
}

func (p *panicError) Error() string { return fmt.Sprintf("panic: %v\n%s", p.value, p.stack) }

func protect(next echo.HandlerFunc, c *echo.Context) (err error) {
	defer func() {
		if v := recover(); v != nil {
			if e, ok := v.(error); ok && errors.Is(e, http.ErrAbortHandler) {
				panic(v)
			}
			err = &panicError{v, debug.Stack()}
		}
	}()
	return next(c)
}

// WriteError sends an error to the client. Unknown errors become a plain 500.
func WriteError(c *echo.Context, err error) {
	if res, e := echo.UnwrapResponse(c.Response()); e == nil && res.Committed {
		return
	}
	var api *errs.HTTPError
	if !errors.As(err, &api) {
		api = fromStatus(err)
	}
	if api.RetryAfter > 0 {
		c.Response().Header().Set("Retry-After", strconv.Itoa(api.RetryAfter))
	}
	if api.Status == http.StatusUnauthorized {
		c.Response().Header().Set("WWW-Authenticate", "Bearer")
	}
	_ = c.JSON(api.Status, api) // the client is gone if this fails
}

func fromStatus(err error) *errs.HTTPError {
	switch code := echo.StatusCode(err); {
	case errors.Is(err, context.Canceled):
		return errs.Unavailable("The request was cancelled")
	case code == http.StatusNotFound:
		return errs.NotFound("Route")
	case code == http.StatusRequestEntityTooLarge:
		return errs.TooLarge()
	case code >= http.StatusBadRequest && code < http.StatusInternalServerError:
		text := http.StatusText(code)
		return &errs.HTTPError{Code: strings.ToUpper(strings.ReplaceAll(text, " ", "_")), Message: text, Status: code}
	}
	return errs.Internal()
}

// Authenticator turns credentials into an identity.
type Authenticator interface {
	Authenticate(ctx context.Context, credential string) (*auth.Identity, error)
}

// Limits holds what Protect needs to restrict callers.
type Limits struct {
	Rate        *limit.Limiter
	Concurrency *limit.Concurrency
	// UserShare is the part of the tenant's rate that one person may use, in percent.
	UserShare int
}

// Protect verifies the caller, the scope and the limits, in this order.
func Protect(a Authenticator, l Limits, scope string) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			ctx := c.Request().Context()
			token, ok := strings.CutPrefix(c.Request().Header.Get("Authorization"), "Bearer ")
			if !ok || token == "" {
				return errs.Unauthorized()
			}
			who, err := a.Authenticate(ctx, token)
			if err != nil {
				return err
			}
			c.Set(identityKey, who)
			if !who.Has(scope) {
				return errs.Forbidden("This needs the " + scope + " scope")
			}
			tenant := who.TenantID.String()
			buckets := []limit.Bucket{{Key: tenant, Rate: who.RequestsPerSec}}
			// An API key usually stands for the whole tenant, so only people get a share.
			if !strings.HasPrefix(who.UserID, "key:") {
				buckets = append(buckets, limit.Bucket{Key: tenant + ":" + who.UserID, Rate: max(who.RequestsPerSec*l.UserShare/100, 1)})
			}
			if ok, wait := l.Rate.Allow(ctx, buckets...); !ok {
				return errs.TooManyRequests("Too many requests", int(math.Ceil(wait.Seconds())))
			}
			release, ok := l.Concurrency.Acquire(tenant, who.MaxConcurrency)
			if !ok {
				return errs.TooManyRequests("Too many requests at the same time", 1)
			}
			defer release()
			c.SetRequest(c.Request().WithContext(auth.WithIdentity(ctx, who)))
			return next(c)
		}
	}
}
