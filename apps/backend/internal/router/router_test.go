package router

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"vectordb/internal/config"
	"vectordb/internal/errs"
	"vectordb/internal/handler"
	"vectordb/internal/lib/auth"
	"vectordb/internal/lib/limit"
	"vectordb/internal/middleware"
	"vectordb/internal/model"
	"vectordb/internal/service"
)

type fakeAuth struct{ scopes []string }

func (f fakeAuth) Authenticate(_ context.Context, token string) (*auth.Identity, error) {
	if token != "good" {
		return nil, errs.Unauthorized()
	}
	return &auth.Identity{TenantID: uuid.MustParse("0198c0de-0000-7000-8000-000000000001"), UserID: "user_1", Scopes: f.scopes, RequestsPerSec: 1000, MaxConcurrency: 100}, nil
}

type fixture struct {
	e   *echo.Echo
	log *bytes.Buffer
	reg *prometheus.Registry
}

func setup(t testing.TB, scopes ...string) *fixture {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	f := &fixture{log: &bytes.Buffer{}, reg: prometheus.NewRegistry()}
	e, err := New(Deps{
		Config: config.Server{MaxBodyBytes: 2048}, Log: zerolog.New(f.log), Metrics: middleware.NewMetrics(f.reg), Auth: fakeAuth{scopes},
		Limits:   middleware.Limits{Rate: limit.New(rdb, 1, time.Now, nil), Concurrency: limit.NewConcurrency(), UserShare: 100},
		Services: Services{&service.Collections{}, &service.Points{}, &service.Admin{}},
		Checks: []handler.Check{
			{Name: "database", Required: true, Run: func(context.Context) error { return errors.New("down") }},
			{Name: "redis", Run: func(context.Context) error { return nil }},
		},
	})
	require.NoError(t, err)
	f.e = e
	return f
}

func (f *fixture) do(method, path, body string, headers ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer good")
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	f.e.ServeHTTP(w, r)
	return w
}

func TestLivenessDoesNotDependOnTheDatabase(t *testing.T) {
	f := setup(t)
	require.Equal(t, 200, f.do("GET", "/livez", "").Code)
	w := f.do("GET", "/readyz", "")
	require.Equal(t, 503, w.Code)
	require.JSONEq(t, `{"status":"not ready","checks":{"database":"down","redis":"ok"}}`, w.Body.String())
}

func TestIdentityAndScopeAreRequired(t *testing.T) {
	f := setup(t, auth.ScopeRead)
	for _, r := range Routes(Services{&service.Collections{}, &service.Points{}, &service.Admin{}}) {
		path := strings.NewReplacer(":name", "dishes", ":id", "x").Replace(r.Path)
		w := f.do(r.Method, path, "{}", "Authorization", "")
		require.Equal(t, 401, w.Code, r.Path)
		require.Equal(t, 401, f.do(r.Method, path, "{}", "Authorization", "Bearer bad").Code, r.Path)
		if r.Scope != auth.ScopeRead {
			require.Equal(t, 403, f.do(r.Method, path, "{}").Code, r.Path)
		}
	}
}

func TestBadInputIsRejected(t *testing.T) {
	f := setup(t, auth.ScopeAdmin)
	const c = "/api/v1/collections"
	valid := `{"name":"dishes","dimensions":3,"model":{"name":"m","version":"1"}`
	for body, want := range map[string]int{
		"": 400, "{": 400, "[]": 400, "null": 400, `"x"`: 400, "{}": 400, "{} {}": 400, "\x00": 400,
		`{"dimensions":"many"}`:                   400,
		valid + `,"tenant_id":"x"}`:               400, // R7: a tenant in the body is refused, not ignored
		valid + `,"shards":65}`:                   400,
		valid + `,"metric":"cosine ; drop"}`:      400,
		`{"name":"` + strings.Repeat("a", 3000):   413,
		`{"name":"Bad Name","dimensions":3}`:      400,
		`{"name":"a","fields":[{"name":1}]}`:      400,
		`{"fields":[{"name":"a","type":"nope"}]}`: 400,
	} {
		w := f.do("POST", c, body)
		require.Equal(t, want, w.Code, "%s -> %s", body, w.Body)
		var e errs.HTTPError
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &e))
	}
	require.Equal(t, 400, f.do("GET", c+"?limit=abc", "").Code)
	require.Equal(t, 400, f.do("GET", c+"?limit=101", "").Code)
	require.Equal(t, 404, f.do("GET", "/nope", "").Code)
	require.Equal(t, 405, f.do("PUT", c, "").Code)
	w := f.do("POST", c, `{"name":"a","dimensions":0,"metric":"x"}`)
	require.Contains(t, w.Body.String(), `"field":"dimensions","error":"must be at least 1"`)
}

func FuzzCreateCollectionNeverPanics(f *testing.F) {
	fx := setup(f, auth.ScopeAdmin)
	f.Add(`{"name":"a"}`)
	f.Add(`{"name":["a"],"fields":{}}`)
	f.Fuzz(func(t *testing.T, body string) {
		r := new(model.CreateCollection)
		if json.Unmarshal([]byte(body), r) == nil && r.Validate() == nil {
			t.Skip("valid requests need a database")
		}
		if w := fx.do("POST", "/api/v1/collections", body); w.Code != 400 && w.Code != 413 && w.Code != 429 {
			t.Fatalf("%d for %q", w.Code, body)
		}
	})
}

func TestEveryRequestGetsItsOwnObject(t *testing.T) {
	e := echo.New()
	e.GET("/:name", handler.Handle(200, func(_ context.Context, r *model.ByName) (*model.ByName, error) {
		first := r.Name
		time.Sleep(time.Millisecond) // give other requests a chance to overwrite it
		if r.Name != first {
			return nil, errors.New("request object is shared")
		}
		return r, nil
	}))
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			w := httptest.NewRecorder()
			e.ServeHTTP(w, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/n%d", i), nil))
			if w.Code != 200 {
				t.Error(w.Body)
			}
		})
	}
	wg.Wait()
}

func TestLogsHoldTheCallerButNoSecrets(t *testing.T) {
	f := setup(t, auth.ScopeRead)
	w := f.do("GET", "/api/v1/collections/BAD?token=s3cret", "", "X-Request-ID", "evil\n{\"level\":\"forged\"}")
	require.NotContains(t, w.Header().Get("X-Request-ID"), "evil")
	line := f.log.String()
	require.Equal(t, 1, strings.Count(line, "\n"))
	require.Contains(t, line, `"user_id":"user_1"`)
	require.Contains(t, line, `"tenant_id":"0198c0de-0000-7000-8000-000000000001"`)
	require.Contains(t, line, `"trace_id"`)
	for _, secret := range []string{"s3cret", "good", "evil"} {
		require.NotContains(t, line, secret)
	}
	require.Equal(t, "abc-1", f.do("GET", "/livez", "", "X-Request-ID", "abc-1").Header().Get("X-Request-ID"))
}

func TestPanicsBecomePlain500s(t *testing.T) {
	f := setup(t)
	f.e.GET("/panic", func(*echo.Context) error { panic("secret detail") })
	w := f.do("GET", "/panic", "")
	require.Equal(t, 500, w.Code)
	require.NotContains(t, w.Body.String(), "secret detail")
	require.Contains(t, f.log.String(), "secret detail")
}

func TestMetricsAreCounted(t *testing.T) {
	f := setup(t)
	f.do("GET", "/livez", "")
	f.do("GET", "/random-1", "")
	f.do("GET", "/random-2", "")
	require.NoError(t, testutil.GatherAndCompare(f.reg, strings.NewReader(`
# HELP vectordb_http_requests_total Requests by route and status.
# TYPE vectordb_http_requests_total counter
vectordb_http_requests_total{method="GET",route="/livez",status="200"} 1
vectordb_http_requests_total{method="GET",route="unmatched",status="404"} 2
`), "vectordb_http_requests_total"))
}

func TestReferenceMatchesTheRoutes(t *testing.T) {
	f := setup(t)
	var spec struct {
		Paths      map[string]map[string]any `json:"paths"`
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	raw := f.do("GET", "/openapi.json", "").Body.Bytes()
	require.NoError(t, json.Unmarshal(raw, &spec))
	documented := map[string]bool{}
	for p, ops := range spec.Paths {
		for m := range ops {
			documented[strings.ToUpper(m)+" "+p] = true
		}
	}
	served := map[string]bool{}
	for _, r := range f.e.Router().Routes() {
		if !strings.HasPrefix(r.Path, "/docs") && r.Path != "/openapi.json" {
			served[r.Method+" "+pathParam.ReplaceAllString(r.Path, "{$1}")] = true
		}
	}
	require.Equal(t, served, documented)
	for _, part := range strings.Split(string(raw), `"#/components/schemas/`)[1:] {
		name, _, _ := strings.Cut(part, `"`)
		require.Contains(t, spec.Components.Schemas, name)
	}
}

func TestDocsLoadNothingFromOtherSites(t *testing.T) {
	f := setup(t)
	w := f.do("GET", "/docs", "")
	require.Equal(t, 200, w.Code)
	require.NotContains(t, w.Body.String(), "http")
	for _, file := range []string{"init.js", "swagger-ui.css", "swagger-ui-bundle.js"} {
		require.Equal(t, 200, f.do("GET", "/docs/"+file, "").Code)
	}
	for _, file := range []string{"nope", "..%2fhandler.go", "%2e%2e"} {
		require.Equal(t, 404, f.do("GET", "/docs/"+file, "").Code, file)
	}
}
