// Package dish holds the first use case: the schema of the dish collection, its search filter, and a generator
// of synthetic dishes.
package dish

import (
	"encoding/json"
	"fmt"
	"time"

	"vectordb/internal/model"
)

// Fields is the schema of a dish collection.
var Fields = []model.Field{
	{Name: "city", Type: "keyword"}, {Name: "diet", Type: "keyword"}, {Name: "price_paise", Type: "int"},
	{Name: "rating", Type: "float"}, {Name: "accepting_orders", Type: "bool"},
	{Name: "opens_min", Type: "int"}, {Name: "closes_min", Type: "int"}, {Name: "location", Type: "geo"},
}

const minutesPerDay = 24 * 60

type cond map[string]any

// Filter turns a dish search into a filter. now must be in the restaurants' time zone.
//
// "Open now" is computed here instead of being stored, so opening and closing cost no writes. A closing time
// past midnight is stored as more than 1,440, so the second condition covers places that opened yesterday.
func Filter(r *model.DishSearch, now time.Time) (json.RawMessage, error) {
	var all []cond
	if !r.IncludeClosed {
		m := now.Hour()*60 + now.Minute()
		all = append(all, cond{"field": "accepting_orders", "eq": true}, cond{"or": []cond{
			{"and": []cond{{"field": "opens_min", "lte": m}, {"field": "closes_min", "gt": m}}},
			{"field": "closes_min", "gt": m + minutesPerDay},
		}})
	}
	if r.City != "" {
		all = append(all, cond{"field": "city", "eq": r.City})
	}
	if len(r.Diet) > 0 {
		all = append(all, cond{"field": "diet", "in": r.Diet})
	}
	if r.MaxPrice > 0 {
		all = append(all, cond{"field": "price_paise", "lte": r.MaxPrice})
	}
	if r.MinRating > 0 {
		all = append(all, cond{"field": "rating", "gte": r.MinRating})
	}
	if r.Near != nil {
		all = append(all, cond{"field": "location", "geo_radius": r.Near})
	}
	if len(all) == 0 {
		return nil, nil
	}
	b, err := json.Marshal(cond{"and": all})
	if err != nil {
		return nil, fmt.Errorf("dish filter: %w", err)
	}
	return b, nil
}
