package dish

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
)

// Dish is one item of a catalogue.
type Dish struct {
	ID         string
	Text       string // what the embedding model sees
	Attributes Attributes
}

// Attributes are the stored fields and the payload that is returned with a result.
type Attributes struct {
	City            string  `json:"city"`
	Diet            string  `json:"diet"`
	PricePaise      int64   `json:"price_paise"`
	Rating          float64 `json:"rating"`
	AcceptingOrders bool    `json:"accepting_orders"`
	OpensMin        int     `json:"opens_min"`
	ClosesMin       int     `json:"closes_min"` // more than 1,440 if it closes after midnight
	Location        Point   `json:"location"`
	Name            string  `json:"name"`
	Restaurant      string  `json:"restaurant"`
}

// Point is a place on the map.
type Point struct {
	Lat float64 `json:"lat"`
	Lon float64 `json:"lon"`
}

// JSON returns the attributes as the API expects them.
func (a *Attributes) JSON() (json.RawMessage, error) {
	b, err := json.Marshal(a)
	if err != nil {
		return nil, fmt.Errorf("dish: encode attributes: %w", err)
	}
	return b, nil
}

// CatalogueSource delivers dishes. A real one would read a restaurant's catalogue events.
type CatalogueSource interface {
	// Next returns up to n dishes, and none at the end.
	Next(ctx context.Context, n int) ([]Dish, error)
}

type city struct {
	name     string
	lat, lon float64
}

var (
	cities = []city{
		{"bengaluru", 12.9716, 77.5946}, {"chennai", 13.0827, 80.2707}, {"mumbai", 19.0760, 72.8777},
		{"delhi", 28.6139, 77.2090}, {"hyderabad", 17.3850, 78.4867}, {"kolkata", 22.5726, 88.3639},
	}
	mains = []struct{ name, diet, note string }{
		{"biryani", "non_veg", "rice layered with spices and saffron"}, {"dosa", "veg", "crisp rice and lentil crepe"},
		{"idli", "vegan", "soft steamed rice cakes, a light breakfast"}, {"butter chicken", "non_veg", "creamy tomato curry"},
		{"paneer tikka", "veg", "smoky grilled cottage cheese"}, {"dal tadka", "vegan", "yellow lentils with cumin, comforting"},
		{"chole bhature", "veg", "chickpea curry with fried bread"}, {"fish curry", "non_veg", "coastal curry with coconut"},
		{"veg pulao", "vegan", "fragrant rice with vegetables"}, {"egg roll", "egg", "street food wrap"},
		{"masala omelette", "egg", "fluffy eggs with onion and chilli"}, {"fruit salad", "vegan", "fresh and light, good for a hot day"},
		{"gulab jamun", "veg", "warm sweet dumplings in syrup"}, {"mutton korma", "non_veg", "slow cooked rich curry"},
		{"rasam soup", "vegan", "hot pepper and tamarind soup, good for a cold"}, {"kathi wrap", "non_veg", "grilled meat in flatbread"},
	}
	styles  = []string{"spicy", "mild", "home style", "smoky", "tangy", "extra hot", "classic", "low oil", "creamy", "garlic"}
	placesA = []string{"Copper", "Banyan", "Monsoon", "Lotus", "Saffron", "Tamarind", "Cardamom", "Clay", "River", "Marigold"}
	placesB = []string{"Kitchen", "Table", "Corner", "House", "Canteen", "Oven", "Courtyard", "Pot"}
	hours   = [][2]int{{7 * 60, 15 * 60}, {11 * 60, 23 * 60}, {12 * 60, 26 * 60}, {18 * 60, 28 * 60}, {0, 24 * 60}}
)

const (
	dishesPerRestaurant = 20
	cityRadius          = 0.12 // degrees, about 13 km
	closedShare         = 0.05
)

// Synthetic invents a catalogue. The same seed always gives the same dishes, and no name belongs to a real business.
type Synthetic struct {
	seed        uint64
	next, total int
}

// NewSynthetic returns a source of total dishes.
func NewSynthetic(seed uint64, total int) *Synthetic { return &Synthetic{seed: seed, total: total} }

// Next implements CatalogueSource.
func (s *Synthetic) Next(ctx context.Context, n int) ([]Dish, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]Dish, 0, max(0, min(n, s.total-s.next)))
	for ; len(out) < n && s.next < s.total; s.next++ {
		out = append(out, s.dish(s.next))
	}
	return out, nil
}

func pick[T any](r *rand.Rand, list []T) T { return list[r.IntN(len(list))] }

func (s *Synthetic) dish(i int) Dish {
	shop := i / dishesPerRestaurant
	place := rand.New(rand.NewPCG(s.seed, uint64(shop))) //nolint:gosec // must be repeatable
	r := rand.New(rand.NewPCG(s.seed+1, uint64(i)<<1|1)) //nolint:gosec // must be repeatable
	c, open := pick(place, cities), pick(place, hours)
	at := Point{c.lat + (place.Float64()*2-1)*cityRadius, c.lon + (place.Float64()*2-1)*cityRadius}
	restaurant := fmt.Sprintf("%s %s %d", pick(place, placesA), pick(place, placesB), shop)
	stars := 3 + 2*math.Sqrt(place.Float64())
	accepting := place.Float64() >= closedShare

	m, style := pick(r, mains), pick(r, styles)
	name := style + " " + m.name
	return Dish{
		ID: fmt.Sprintf("dish-%d", i), Text: name + ", " + m.note,
		Attributes: Attributes{
			City: c.name, Diet: m.diet, PricePaise: int64(60+r.IntN(500)) * 100, Rating: math.Round(stars*10) / 10,
			AcceptingOrders: accepting, OpensMin: open[0], ClosesMin: open[1], Location: at, Name: name, Restaurant: restaurant,
		},
	}
}
