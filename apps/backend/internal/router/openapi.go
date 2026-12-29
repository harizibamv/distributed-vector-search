package router

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"vectordb/internal/errs"
	"vectordb/internal/model"
)

type object = map[string]any

// Spec generates the OpenAPI document from the routes and their Go types, so it cannot drift from the code.
func Spec(routes []Route) ([]byte, error) {
	g := &generator{schemas: object{}}
	paths := object{}
	add := func(path, method string, op object) {
		if paths[path] == nil {
			paths[path] = object{}
		}
		paths[path].(object)[strings.ToLower(method)] = op
	}
	fail := object{"description": "Error", "content": jsonBody(g.ref(reflect.TypeFor[errs.HTTPError]()))}
	for _, r := range routes {
		params, body := g.request(r)
		op := object{
			"summary": r.Summary, "operationId": operationID(r), "description": "Needs the `" + r.Scope + "` scope.",
			"tags": []string{tag(r.Path)}, "security": []object{{"bearer": []string{}}},
			"responses": object{
				strconv.Itoa(r.Status): object{"description": http.StatusText(r.Status), "content": jsonBody(g.ref(r.Response))},
				"default":              fail,
			},
		}
		if len(params) > 0 {
			op["parameters"] = params
		}
		if body != nil {
			op["requestBody"] = object{"required": true, "content": jsonBody(body)}
		}
		add(pathParam.ReplaceAllString(r.Path, "{$1}"), r.Method, op)
	}
	health := object{"description": "State", "content": jsonBody(g.ref(reflect.TypeFor[model.Health]()))}
	add("/livez", "get", object{"summary": "Is the process running?", "tags": []string{"health"}, "responses": object{"200": health}})
	add("/readyz", "get", object{"summary": "Can the process serve requests?", "tags": []string{"health"}, "responses": object{"200": health, "503": health}})
	b, err := json.Marshal(object{
		"openapi": "3.1.0",
		"info": object{
			"title": "Distributed vector search", "version": "1",
			"description": "Send an API key or a token as `Authorization: Bearer ...`. The tenant always comes from it.",
		},
		"paths": paths,
		"components": object{
			"schemas": g.schemas, "securitySchemes": object{"bearer": object{"type": "http", "scheme": "bearer"}},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("openapi: %w", err)
	}
	return b, nil
}

var (
	pathParam = regexp.MustCompile(`:([a-z_]+)`)
	nonWord   = regexp.MustCompile(`[^A-Za-z0-9]+`)
	pkgPath   = regexp.MustCompile(`[A-Za-z0-9_./]*[./]`)
)

func jsonBody(schema object) object { return object{"application/json": object{"schema": schema}} }

func operationID(r Route) string {
	return strings.ToLower(r.Method) + nonWord.ReplaceAllString(strings.TrimPrefix(r.Path, "/api/v1"), "_")
}

func tag(path string) string {
	part, _, _ := strings.Cut(strings.TrimPrefix(path, "/api/v1/"), "/")
	return part
}

type generator struct{ schemas object }

// request splits a request type into parameters and a body.
func (g *generator) request(r Route) (params []object, body object) {
	for f := range fields(r.Request) {
		for _, in := range []string{"param", "query"} {
			name := f.Tag.Get(in)
			if name == "" {
				continue
			}
			where := map[string]string{"param": "path", "query": "query"}[in]
			params = append(params, object{"name": name, "in": where, "required": in == "param", "schema": g.field(f)})
		}
	}
	if r.Method == http.MethodPost && !strings.HasSuffix(r.Path, "/snapshots") || r.Method == http.MethodPatch {
		body = g.ref(r.Request)
	}
	return params, body
}

// fields yields the fields of a struct, with those of embedded structs in place.
func fields(t reflect.Type) func(func(reflect.StructField) bool) {
	return func(yield func(reflect.StructField) bool) {
		for _, f := range reflect.VisibleFields(t) {
			if f.IsExported() && !f.Anonymous && !yield(f) {
				return
			}
		}
	}
}

func (g *generator) ref(t reflect.Type) object {
	name := nonWord.ReplaceAllString(pkgPath.ReplaceAllString(t.Name(), ""), "")
	if _, ok := g.schemas[name]; !ok {
		g.schemas[name] = object{} // stops recursion
		props, required := object{}, []string{}
		for f := range fields(t) {
			n, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			if n == "" || n == "-" {
				continue
			}
			props[n] = g.field(f)
			if strings.Contains(","+f.Tag.Get("validate")+",", ",required,") {
				required = append(required, n)
			}
		}
		s := object{"type": "object", "properties": props}
		if len(required) > 0 {
			s["required"] = required
		}
		g.schemas[name] = s
	}
	return object{"$ref": "#/components/schemas/" + name}
}

// field adds the limits from the validate tag to the type's schema.
func (g *generator) field(f reflect.StructField) object {
	s := g.schema(f.Type)
	rules, _, _ := strings.Cut(f.Tag.Get("validate"), ",dive")
	for rule := range strings.SplitSeq(rules, ",") {
		key, arg, _ := strings.Cut(rule, "=")
		n, err := strconv.ParseFloat(arg, 64)
		switch {
		case key == "oneof":
			s["enum"] = strings.Fields(arg)
		case (key == "min" || key == "max") && err == nil:
			s[limitName(key, s["type"])] = n
		}
	}
	return s
}

func limitName(key string, typ any) string {
	suffix := map[any]string{"string": "Length", "array": "Items"}[typ]
	if suffix == "" {
		return key + "imum"
	}
	return key + suffix
}

func (g *generator) schema(t reflect.Type) object {
	switch t {
	case reflect.TypeFor[time.Time]():
		return object{"type": "string", "format": "date-time"}
	case reflect.TypeFor[uuid.UUID]():
		return object{"type": "string", "format": "uuid"}
	case reflect.TypeFor[json.RawMessage]():
		return object{"type": "object", "additionalProperties": true}
	}
	switch t.Kind() {
	case reflect.Pointer:
		return g.schema(t.Elem())
	case reflect.Struct:
		return g.ref(t)
	case reflect.Slice:
		return object{"type": "array", "items": g.schema(t.Elem())}
	case reflect.Map:
		return object{"type": "object", "additionalProperties": g.schema(t.Elem())}
	case reflect.Bool:
		return object{"type": "boolean"}
	case reflect.Float32, reflect.Float64:
		return object{"type": "number"}
	case reflect.String:
		return object{"type": "string"}
	default:
		return object{"type": "integer"}
	}
}
