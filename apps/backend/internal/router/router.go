// Package router holds the list of routes. The API reference is generated from the same list.
package router

import (
	"context"
	"net/http"
	"reflect"
	"time"

	"github.com/labstack/echo/v5"
	echomw "github.com/labstack/echo/v5/middleware"
	"github.com/rs/zerolog"

	"vectordb/internal/config"
	"vectordb/internal/handler"
	"vectordb/internal/lib/auth"
	"vectordb/internal/middleware"
	"vectordb/internal/service"
	"vectordb/internal/validation"
)

// Services are what the routes call.
type Services struct {
	Collections *service.Collections
	Points      *service.Points
	Admin       *service.Admin
}

// Route describes one endpoint.
type Route struct {
	Method, Path, Scope, Summary string
	Status                       int
	Request, Response            reflect.Type
	serve                        echo.HandlerFunc
}

func route[Req, Res any, P interface {
	*Req
	validation.Validatable
}](method, path, scope string, status int, summary string, serve func(context.Context, P) (*Res, error)) Route {
	return Route{
		Method: method, Path: path, Scope: scope, Status: status, Summary: summary,
		Request: reflect.TypeFor[Req](), Response: reflect.TypeFor[Res](), serve: handler.Handle(status, serve),
	}
}

// Routes lists the API.
func Routes(s Services) []Route {
	const (
		get, post, patch, del = http.MethodGet, http.MethodPost, http.MethodPatch, http.MethodDelete
		ok, accepted          = http.StatusOK, http.StatusAccepted
		collections           = "/api/v1/collections"
		one                   = collections + "/:name"
	)
	c, p, a := s.Collections, s.Points, s.Admin
	return []Route{
		route(post, collections, auth.ScopeAdmin, accepted, "Create a collection", c.Create),
		route(get, collections, auth.ScopeRead, ok, "List collections", c.List),
		route(get, one, auth.ScopeRead, ok, "Read a collection", c.Get),
		route(del, one, auth.ScopeAdmin, accepted, "Delete a collection", c.Delete),
		route(post, one+"/points", auth.ScopeWrite, ok, "Store up to 500 items", p.Upsert),
		route(patch, one+"/points", auth.ScopeWrite, ok, "Change attributes of up to 500 items", p.Patch),
		route(post, one+"/points/delete", auth.ScopeWrite, ok, "Delete up to 500 items", p.Delete),
		route(get, one+"/points/:id", auth.ScopeRead, ok, "Read an item", p.Get),
		route(post, one+"/search", auth.ScopeRead, ok, "Find the nearest items to a vector", p.Search),
		route(post, "/api/v1/dishes/search", auth.ScopeRead, ok, "Find dishes from a description", p.Dishes),
		route(get, "/api/v1/operations/:id", auth.ScopeRead, ok, "Follow a long operation", c.Operation),
		route(get, "/api/v1/admin/cluster", auth.ScopeOperator, ok, "Show nodes, shards and replication lag", a.Cluster),
		route(post, "/api/v1/admin/shard-moves", auth.ScopeOperator, accepted, "Move a replica to another node", a.MoveShard),
		route(post, "/api/v1/admin/collections/:id/snapshots", auth.ScopeOperator, accepted, "Take a snapshot", a.Snapshot),
		route(get, "/api/v1/admin/operations/:id", auth.ScopeOperator, ok, "Follow a move or a snapshot", c.Operation),
	}
}

// Deps is everything the router needs.
type Deps struct {
	Config   config.Server
	Log      zerolog.Logger
	Metrics  *middleware.Metrics
	Auth     middleware.Authenticator
	Limits   middleware.Limits
	Services Services
	Checks   []handler.Check
}

const readyTimeout = 2 * time.Second

// New builds the HTTP handler.
func New(d Deps) (*echo.Echo, error) {
	e := echo.New()
	e.HTTPErrorHandler = middleware.WriteError
	e.Use(middleware.Observe(d.Log, d.Metrics), echomw.SecureWithConfig(echomw.SecureConfig{
		ContentTypeNosniff: "nosniff", XFrameOptions: "DENY", ReferrerPolicy: "no-referrer", HSTSMaxAge: 31536000,
	}))
	if len(d.Config.CORSOrigins) > 0 {
		e.Use(echomw.CORSWithConfig(echomw.CORSConfig{
			AllowOrigins: d.Config.CORSOrigins, AllowHeaders: []string{"Authorization", "Content-Type"},
		}))
	}
	e.Use(echomw.BodyLimit(d.Config.MaxBodyBytes))

	routes := Routes(d.Services)
	for _, r := range routes {
		e.Add(r.Method, r.Path, r.serve, middleware.Protect(d.Auth, d.Limits, r.Scope))
	}
	spec, err := Spec(routes)
	if err != nil {
		return nil, err
	}
	e.GET("/livez", handler.Live)
	e.GET("/readyz", handler.Ready(readyTimeout, d.Checks))
	e.GET("/openapi.json", func(c *echo.Context) error { return c.JSONBlob(http.StatusOK, spec) })
	e.GET("/docs", handler.Docs)
	e.GET("/docs/:file", handler.Docs)
	return e, nil
}
