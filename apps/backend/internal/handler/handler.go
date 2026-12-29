// Package handler connects HTTP requests to services. Handlers hold no business rules.
package handler

import (
	"context"
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strconv"
	"sync"
	"time"

	"github.com/labstack/echo/v5"

	"vectordb/internal/errs"
	"vectordb/internal/model"
	"vectordb/internal/validation"
)

// Handle binds, validates and serves one kind of request. Every call gets its own request object.
func Handle[Req, Res any, P interface {
	*Req
	validation.Validatable
}](status int, serve func(context.Context, P) (*Res, error)) echo.HandlerFunc {
	return func(c *echo.Context) error {
		req := P(new(Req))
		if err := validation.Bind(c, req); err != nil {
			return err
		}
		res, err := serve(c.Request().Context(), req)
		if err != nil {
			return err
		}
		return c.JSON(status, res)
	}
}

// Check tests one dependency.
type Check struct {
	Name string
	// Required checks make the process not ready. The others are only reported.
	Required bool
	Run      func(context.Context) error
}

// Live reports that the process runs. It checks nothing else: restarting the API does not repair a database.
func Live(c *echo.Context) error { return c.JSON(http.StatusOK, model.Health{Status: "ok"}) }

// Ready runs all checks at once and reports whether the process should get traffic.
func Ready(timeout time.Duration, checks []Check) echo.HandlerFunc {
	return func(c *echo.Context) error {
		ctx, cancel := context.WithTimeout(c.Request().Context(), timeout)
		defer cancel()
		results := make([]error, len(checks))
		var wg sync.WaitGroup
		for i, k := range checks {
			wg.Go(func() { results[i] = k.Run(ctx) })
		}
		wg.Wait()
		h, status := model.Health{Status: "ready", Checks: map[string]string{}}, http.StatusOK
		for i, k := range checks {
			h.Checks[k.Name] = "ok"
			if results[i] == nil {
				continue
			}
			h.Checks[k.Name] = "down"
			if k.Required {
				h.Status, status = "not ready", http.StatusServiceUnavailable
			}
		}
		return c.JSON(status, h)
	}
}

//go:embed swagger
var swagger embed.FS

// Docs serves the API reference from this binary, so no other site can change it.
func Docs(c *echo.Context) error {
	name := c.Param("file")
	if name == "" {
		name = "index.html"
	}
	if name != path.Base(name) {
		return errs.NotFound("File")
	}
	b, err := fs.ReadFile(swagger, "swagger/"+name)
	if err != nil {
		return errs.NotFound("File")
	}
	types := map[string]string{".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8"}
	t, ok := types[path.Ext(name)]
	if !ok {
		t = "text/plain; charset=utf-8"
	}
	h := c.Response().Header()
	h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:")
	h.Set("Content-Length", strconv.Itoa(len(b)))
	return c.Blob(http.StatusOK, t, b)
}
