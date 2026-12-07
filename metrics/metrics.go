// Package metrics contains low-overhead process metrics and a Prometheus text exposition handler.
package metrics

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

type Counter struct{ value atomic.Uint64 }

func (c *Counter) Inc()          { c.value.Add(1) }
func (c *Counter) Add(v uint64)  { c.value.Add(v) }
func (c *Counter) Value() uint64 { return c.value.Load() }

type Gauge struct{ value atomic.Int64 }

func (g *Gauge) Set(v int64)  { g.value.Store(v) }
func (g *Gauge) Add(v int64)  { g.value.Add(v) }
func (g *Gauge) Value() int64 { return g.value.Load() }

type Histogram struct {
	mu     sync.Mutex
	bounds []float64
	counts []uint64
	sum    float64
	count  uint64
}

func NewHistogram(bounds ...float64) *Histogram {
	b := append([]float64(nil), bounds...)
	for _, bound := range b {
		if math.IsNaN(bound) || math.IsInf(bound, 0) {
			panic("metrics: histogram bounds must be finite")
		}
	}
	sort.Float64s(b)
	for i := 1; i < len(b); i++ {
		if b[i] == b[i-1] {
			panic("metrics: histogram bounds must be unique")
		}
	}
	return &Histogram{bounds: b, counts: make([]uint64, len(b)+1)}
}
func (h *Histogram) Observe(v float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sum += v
	h.count++
	for i, b := range h.bounds {
		if v <= b {
			h.counts[i]++
			return
		}
	}
	h.counts[len(h.bounds)]++
}
func (h *Histogram) snapshot() ([]float64, []uint64, float64, uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]float64(nil), h.bounds...), append([]uint64(nil), h.counts...), h.sum, h.count
}

type Registry struct {
	mu         sync.RWMutex
	counters   map[string]*Counter
	gauges     map[string]*Gauge
	histograms map[string]*Histogram
}

func NewRegistry() *Registry {
	return &Registry{counters: map[string]*Counter{}, gauges: map[string]*Gauge{}, histograms: map[string]*Histogram{}}
}
func validName(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		if !(r == '_' || r == ':' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9')) {
			return false
		}
	}
	return true
}
func (r *Registry) Counter(name string) *Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !validName(name) {
		panic("metrics: invalid metric name: " + name)
	}
	if r.gauges[name] != nil || r.histograms[name] != nil {
		panic("metrics: metric name already used: " + name)
	}
	if r.counters[name] == nil {
		r.counters[name] = &Counter{}
	}
	return r.counters[name]
}
func (r *Registry) Gauge(name string) *Gauge {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !validName(name) {
		panic("metrics: invalid metric name: " + name)
	}
	if r.counters[name] != nil || r.histograms[name] != nil {
		panic("metrics: metric name already used: " + name)
	}
	if r.gauges[name] == nil {
		r.gauges[name] = &Gauge{}
	}
	return r.gauges[name]
}
func (r *Registry) Histogram(name string, bounds ...float64) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !validName(name) {
		panic("metrics: invalid metric name: " + name)
	}
	if r.counters[name] != nil || r.gauges[name] != nil {
		panic("metrics: metric name already used: " + name)
	}
	if r.histograms[name] == nil {
		r.histograms[name] = NewHistogram(bounds...)
	}
	return r.histograms[name]
}

func (r *Registry) WritePrometheus(w io.Writer) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.counters)+len(r.gauges)+len(r.histograms))
	for n := range r.counters {
		names = append(names, n)
	}
	for n := range r.gauges {
		names = append(names, n)
	}
	for n := range r.histograms {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if c := r.counters[n]; c != nil {
			if _, err := fmt.Fprintf(w, "# TYPE %s counter\n%s %d\n", n, n, c.Value()); err != nil {
				return err
			}
			continue
		}
		if g := r.gauges[n]; g != nil {
			if _, err := fmt.Fprintf(w, "# TYPE %s gauge\n%s %d\n", n, n, g.Value()); err != nil {
				return err
			}
			continue
		}
		if h := r.histograms[n]; h != nil {
			bounds, counts, sum, count := h.snapshot()
			if _, err := fmt.Fprintf(w, "# TYPE %s histogram\n", n); err != nil {
				return err
			}
			var cumulative uint64
			for i, b := range bounds {
				cumulative += counts[i]
				if _, err := fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", n, b, cumulative); err != nil {
					return err
				}
			}
			cumulative += counts[len(counts)-1]
			if _, err := fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %g\n%s_count %d\n", n, cumulative, n, sum, n, count); err != nil {
				return err
			}
		}
	}
	return nil
}
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if err := r.WritePrometheus(w); err != nil {
			http.Error(w, strings.TrimSpace(err.Error()), 500)
		}
	})
}
