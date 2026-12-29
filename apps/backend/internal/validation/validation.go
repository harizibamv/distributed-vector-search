// Package validation binds requests and reports invalid fields.
package validation

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"regexp"
	"strings"

	"github.com/go-playground/validator/v10"
	"github.com/labstack/echo/v5"

	"vectordb/internal/errs"
)

// Validatable is a request that can check itself.
type Validatable interface{ Validate() error }

// FieldErrors reports problems that struct tags cannot express.
type FieldErrors []errs.FieldError

func (FieldErrors) Error() string { return "validation failed" }

var (
	validate   = newValidator()
	nameRegexp = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
)

func newValidator() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(f reflect.StructField) string {
		for _, tag := range []string{"json", "param", "query"} {
			if name, _, _ := strings.Cut(f.Tag.Get(tag), ","); name != "" && name != "-" {
				return name
			}
		}
		return f.Name
	})
	if err := v.RegisterValidation("name", func(l validator.FieldLevel) bool { return nameRegexp.MatchString(l.Field().String()) }); err != nil {
		panic(err)
	}
	return v
}

// Struct checks the validate tags of v.
func Struct(v any) error { return validate.Struct(v) }

// Bind fills req from the path, the query and a JSON body, and validates it. It never inspects the text of
// an error, so malformed input cannot make it panic.
func Bind(c *echo.Context, req Validatable) error {
	if err := echo.BindPathValues(c, req); err != nil {
		return errs.BadRequest("Invalid path parameter").WithCause(err)
	}
	if err := echo.BindQueryParams(c, req); err != nil {
		return errs.BadRequest("Invalid query parameter").WithCause(err)
	}
	if m := c.Request().Method; m == http.MethodPost || m == http.MethodPatch || m == http.MethodPut {
		if err := decode(c.Request().Body, req); err != nil {
			return err
		}
	}
	err := req.Validate()
	if err == nil {
		return nil
	}
	return Explain(err)
}

func decode(body io.Reader, into any) error {
	d := json.NewDecoder(body)
	d.DisallowUnknownFields()
	err := d.Decode(into)
	if err == nil {
		if _, extra := d.Token(); errors.Is(extra, io.EOF) {
			return nil
		}
		return errs.BadRequest("The body must hold exactly one JSON object")
	}
	var typeErr *json.UnmarshalTypeError
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge), errors.Is(err, echo.ErrStatusRequestEntityTooLarge):
		return errs.TooLarge()
	case errors.As(err, &typeErr):
		return errs.BadRequest("Wrong type in the JSON body", errs.FieldError{Field: typeErr.Field, Error: "must be " + typeErr.Type.String()})
	case errors.Is(err, io.EOF):
		return errs.BadRequest("A JSON body is required")
	}
	return errs.BadRequest("The body is not valid JSON or has unknown fields").WithCause(err)
}

// Explain converts a validation error of any type.
func Explain(err error) error {
	var api *errs.HTTPError
	if errors.As(err, &api) {
		return api
	}
	var custom FieldErrors
	if errors.As(err, &custom) {
		return errs.BadRequest("Validation failed", custom...)
	}
	var list validator.ValidationErrors
	if !errors.As(err, &list) {
		return errs.BadRequest("Validation failed").WithCause(err)
	}
	fields := make([]errs.FieldError, len(list))
	for i, e := range list {
		_, path, _ := strings.Cut(e.Namespace(), ".")
		fields[i] = errs.FieldError{Field: path, Error: message(e)}
	}
	return errs.BadRequest("Validation failed", fields...)
}

func message(e validator.FieldError) string {
	unit := ""
	switch e.Kind() { //nolint:exhaustive // other kinds have no unit
	case reflect.String:
		unit = " characters"
	case reflect.Slice, reflect.Map:
		unit = " items"
	}
	switch e.Tag() {
	case "required":
		return "is required"
	case "min", "gte":
		return fmt.Sprintf("must be at least %s%s", e.Param(), unit)
	case "max", "lte":
		return fmt.Sprintf("must be at most %s%s", e.Param(), unit)
	case "oneof":
		return "must be one of: " + e.Param()
	case "name":
		return "must start with a letter and use only a-z, 0-9, _ and -"
	}
	return "is not valid (" + e.Tag() + ")"
}
