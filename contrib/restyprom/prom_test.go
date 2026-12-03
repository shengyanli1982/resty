package restyprom

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// errorRegisterer is a prometheus.Registerer whose Register always fails
// with err. MustRegister/Unregister complete the interface (client_golang
// v1.19.1 Registerer has three methods) and follow the standard semantics.
type errorRegisterer struct{ err error }

func (r errorRegisterer) Register(prometheus.Collector) error { return r.err }

func (r errorRegisterer) MustRegister(cs ...prometheus.Collector) {
	for _, c := range cs {
		if err := r.Register(c); err != nil {
			panic(err)
		}
	}
}

func (r errorRegisterer) Unregister(prometheus.Collector) bool { return false }

// staleCollectorRegisterer always reports AlreadyRegisteredError pointing at
// existing, no matter which collector is handed in. It lets tests exercise
// the existing-collector type mismatch branch of registerOrReuse.
type staleCollectorRegisterer struct{ existing prometheus.Collector }

func (r staleCollectorRegisterer) Register(prometheus.Collector) error {
	return prometheus.AlreadyRegisteredError{ExistingCollector: r.existing}
}

func (r staleCollectorRegisterer) MustRegister(cs ...prometheus.Collector) {
	for _, c := range cs {
		if err := r.Register(c); err != nil {
			panic(err)
		}
	}
}

func (r staleCollectorRegisterer) Unregister(prometheus.Collector) bool { return false }

// noUnregister delegates registration to the wrapped registerer but ignores
// Unregister, modelling an environment where collectors cannot be released.
type noUnregister struct{ reg prometheus.Registerer }

func (r noUnregister) Register(c prometheus.Collector) error { return r.reg.Register(c) }

func (r noUnregister) MustRegister(cs ...prometheus.Collector) { r.reg.MustRegister(cs...) }

func (r noUnregister) Unregister(prometheus.Collector) bool { return false }

// gatheredNames returns the metric family names currently in g.
func gatheredNames(t *testing.T, g prometheus.Gatherer) map[string]bool {
	t.Helper()
	mfs, err := g.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	names := make(map[string]bool, len(mfs))
	for _, mf := range mfs {
		names[mf.GetName()] = true
	}
	return names
}

func TestRegisterOrReuse(t *testing.T) {
	opts := prometheus.CounterOpts{Name: "test_counter_total", Help: "test"}
	newVec := func() *prometheus.CounterVec {
		return prometheus.NewCounterVec(opts, []string{"a"})
	}

	t.Run("fresh registration owns collector", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		c := newVec()
		got, owned := registerOrReuse(reg, c)
		if !owned {
			t.Error("owned = false, want true on fresh registration")
		}
		if got != c {
			t.Error("registerOrReuse must return the collector it registered")
		}
	})

	t.Run("duplicate reuses existing collector", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		first := newVec()
		if _, owned := registerOrReuse(reg, first); !owned {
			t.Fatal("first registration must own the collector")
		}
		second := newVec() // Identical descriptor.
		got, owned := registerOrReuse(reg, second)
		if owned {
			t.Error("owned = true, want false when reusing")
		}
		if got != first {
			t.Error("registerOrReuse must return the already-registered collector")
		}
	})

	t.Run("existing collector type mismatch degrades to zero", func(t *testing.T) {
		reg := staleCollectorRegisterer{existing: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "whatever", Help: "whatever",
		})}
		got, owned := registerOrReuse(reg, newVec())
		if owned {
			t.Error("owned = true, want false on type mismatch")
		}
		if got != nil {
			t.Error("got non-nil collector, want zero value on type mismatch")
		}
	})

	t.Run("other registration error degrades to zero", func(t *testing.T) {
		reg := errorRegisterer{err: errors.New("boom")}
		got, owned := registerOrReuse(reg, newVec())
		if owned {
			t.Error("owned = true, want false on generic error")
		}
		if got != nil {
			t.Error("got non-nil collector, want zero value on generic error")
		}
	})
}

func TestNewRecorderDefaults(t *testing.T) {
	reg := prometheus.NewRegistry()
	rec := NewRecorder(reg)

	pr, ok := rec.(*prometheusRecorder)
	if !ok {
		t.Fatalf("NewRecorder returned %T, want *prometheusRecorder", rec)
	}
	if !pr.ownedRequests || !pr.ownedDuration || !pr.ownedRetries || !pr.ownedActive {
		t.Error("fresh registry: all four collectors must be owned")
	}

	rec.RecordRequest("GET", "example.com", 200, 5*time.Millisecond, nil)
	rec.RecordRetry("GET", "example.com", 1)
	rec.RecordActiveRequests("GET", "example.com", 1)

	// Default namespace "resty" + subsystem "http_client" (15-eco §3.3).
	const expected = `# HELP resty_http_client_requests_total Total number of HTTP requests completed.
# TYPE resty_http_client_requests_total counter
resty_http_client_requests_total{host="example.com",method="GET",status_code="200"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected),
		"resty_http_client_requests_total"); err != nil {
		t.Error(err)
	}

	names := gatheredNames(t, reg)
	for _, want := range []string{
		"resty_http_client_requests_total",
		"resty_http_client_request_duration_seconds",
		"resty_http_client_retries_total",
		"resty_http_client_active_requests",
	} {
		if !names[want] {
			t.Errorf("metric family %q not registered", want)
		}
	}
}

func TestNewRecorderOptions(t *testing.T) {
	reg := prometheus.NewRegistry()
	buckets := []float64{0.1, 1, 10}
	rec := NewRecorder(reg,
		WithNamespace("myapp"),
		WithSubsystem("hc"),
		WithConstLabels(prometheus.Labels{"service": "user-svc"}),
		WithBuckets(buckets),
	)

	rec.RecordRequest("POST", "api.example.com", 201, 250*time.Millisecond, nil)

	// Namespace/subsystem/const labels applied to the counter.
	const expected = `# HELP myapp_hc_requests_total Total number of HTTP requests completed.
# TYPE myapp_hc_requests_total counter
myapp_hc_requests_total{host="api.example.com",method="POST",service="user-svc",status_code="201"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected),
		"myapp_hc_requests_total"); err != nil {
		t.Error(err)
	}

	// Custom buckets and const labels applied to the duration histogram.
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	var found bool
	for _, mf := range mfs {
		if mf.GetName() != "myapp_hc_request_duration_seconds" {
			continue
		}
		found = true
		for _, m := range mf.GetMetric() {
			h := m.GetHistogram()
			if got := len(h.GetBucket()); got != len(buckets) {
				t.Errorf("histogram buckets = %d, want %d", got, len(buckets))
				continue
			}
			for i, b := range h.GetBucket() {
				if b.GetUpperBound() != buckets[i] {
					t.Errorf("bucket[%d] upper bound = %v, want %v",
						i, b.GetUpperBound(), buckets[i])
				}
			}
			// 250ms lands in the 1s bucket: cumulative [0, 1, 1].
			if c := h.GetBucket(); c[0].GetCumulativeCount() != 0 ||
				c[1].GetCumulativeCount() != 1 || c[2].GetCumulativeCount() != 1 {
				t.Errorf("unexpected cumulative bucket counts for 250ms observation")
			}
			var hasConstLabel bool
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "service" && lp.GetValue() == "user-svc" {
					hasConstLabel = true
				}
			}
			if !hasConstLabel {
				t.Error("histogram missing const label service=user-svc")
			}
		}
	}
	if !found {
		t.Error("myapp_hc_request_duration_seconds not registered")
	}
}

func TestNewRecorderWithWrappedRegisterer(t *testing.T) {
	reg := prometheus.NewRegistry()
	wrapped := prometheus.WrapRegistererWith(prometheus.Labels{"client": "orders"}, reg)
	rec := NewRecorder(wrapped)

	rec.RecordRequest("GET", "w.example.com", 200, time.Millisecond, nil)

	const expected = `# HELP resty_http_client_requests_total Total number of HTTP requests completed.
# TYPE resty_http_client_requests_total counter
resty_http_client_requests_total{client="orders",host="w.example.com",method="GET",status_code="200"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected),
		"resty_http_client_requests_total"); err != nil {
		t.Error(err)
	}
}

func TestSharedRegistryReusesCollectors(t *testing.T) {
	reg := prometheus.NewRegistry()
	rec1 := NewRecorder(reg) // First registration: owned.
	rec2 := NewRecorder(reg) // Second on the same registry: must not panic.

	pr1 := rec1.(*prometheusRecorder)
	pr2 := rec2.(*prometheusRecorder)
	if pr2.ownedRequests || pr2.ownedDuration || pr2.ownedRetries || pr2.ownedActive {
		t.Error("second recorder must not own reused collectors")
	}
	if pr1.requestsTotal != pr2.requestsTotal ||
		pr1.requestDuration != pr2.requestDuration ||
		pr1.retriesTotal != pr2.retriesTotal ||
		pr1.activeRequests != pr2.activeRequests {
		t.Error("recorders sharing a registry must share the same collectors")
	}

	const host = "shared.example.com"
	const n1, n2 = 3, 2
	for i := 0; i < n1; i++ {
		rec1.RecordRequest("GET", host, 200, time.Millisecond, nil)
	}
	for i := 0; i < n2; i++ {
		rec2.RecordRequest("GET", host, 200, time.Millisecond, nil)
	}
	if got, want := testutil.ToFloat64(
		pr1.requestsTotal.WithLabelValues("GET", host, "200")), float64(n1+n2); got != want {
		t.Errorf("requests_total = %v, want %v (both recorders aggregate)", got, want)
	}
}

func TestRecordNRequestSemantics(t *testing.T) {
	reg := prometheus.NewRegistry()
	rec := NewRecorder(reg)
	pr := rec.(*prometheusRecorder)

	const n = 7
	const host = "api.example.com"
	retries := 0
	for i := 0; i < n; i++ {
		rec.RecordActiveRequests("GET", host, 1)
		if i%3 == 0 {
			rec.RecordRetry("GET", host, i+1)
			retries++
		}
		status, err := 200, error(nil)
		if i == n-1 {
			status, err = 503, errors.New("service unavailable")
		}
		rec.RecordRequest("GET", host, status, time.Duration(i+1)*time.Millisecond, err)
		rec.RecordActiveRequests("GET", host, -1)
	}

	// requests_total == N across all status_code series.
	if got := testutil.ToFloat64(
		pr.requestsTotal.WithLabelValues("GET", host, "200")); got != n-1 {
		t.Errorf("requests_total{200} = %v, want %v", got, n-1)
	}
	if got := testutil.ToFloat64(
		pr.requestsTotal.WithLabelValues("GET", host, "503")); got != 1 {
		t.Errorf("requests_total{503} = %v, want 1", got)
	}

	// retries_total correct (attempt values do not change the count).
	if got := testutil.ToFloat64(
		pr.retriesTotal.WithLabelValues("GET", host)); got != float64(retries) {
		t.Errorf("retries_total = %v, want %v", got, retries)
	}

	// Active gauge is back to zero after N balanced +1/-1 pairs.
	if got := testutil.ToFloat64(
		pr.activeRequests.WithLabelValues("GET", host)); got != 0 {
		t.Errorf("active_requests = %v, want 0", got)
	}

	// Histogram observed exactly N samples.
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	var samples uint64
	for _, mf := range mfs {
		if mf.GetName() != "resty_http_client_request_duration_seconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			samples += m.GetHistogram().GetSampleCount()
		}
	}
	if samples != n {
		t.Errorf("histogram sample count = %d, want %d", samples, n)
	}
}

func TestRecordActiveRequests(t *testing.T) {
	reg := prometheus.NewRegistry()
	rec := NewRecorder(reg)
	pr := rec.(*prometheusRecorder)
	gauge := pr.activeRequests.WithLabelValues("PUT", "h.example.com")

	steps := []struct {
		delta int
		want  float64
	}{
		{3, 3},  // Positive delta adds.
		{-1, 2}, // Negative delta subtracts.
		{0, 2},  // Zero delta is a no-op.
		{-2, 0}, // Back to zero.
	}
	for _, s := range steps {
		rec.RecordActiveRequests("PUT", "h.example.com", s.delta)
		if got := testutil.ToFloat64(gauge); got != s.want {
			t.Errorf("after delta %+d: active_requests = %v, want %v", s.delta, got, s.want)
		}
	}
}

func TestUnregisterOwnedCollectors(t *testing.T) {
	reg := prometheus.NewRegistry()
	rec := NewRecorder(reg)
	rec.RecordRequest("GET", "u.example.com", 200, time.Millisecond, nil)
	if len(gatheredNames(t, reg)) == 0 {
		t.Fatal("expected metric families before Unregister")
	}

	rec.(*prometheusRecorder).Unregister()

	if n := len(gatheredNames(t, reg)); n != 0 {
		t.Errorf("metric families after Unregister = %d, want 0", n)
	}
}

func TestUnregisterKeepsReusedCollectors(t *testing.T) {
	reg := prometheus.NewRegistry()
	rec1 := NewRecorder(reg)
	rec2 := NewRecorder(reg) // Reuses rec1's collectors, owns nothing.
	rec1.RecordRequest("GET", "u1.example.com", 200, time.Millisecond, nil)

	rec2.(*prometheusRecorder).Unregister()

	names := gatheredNames(t, reg)
	if !names["resty_http_client_requests_total"] {
		t.Error("rec2.Unregister must not remove reused collectors")
	}
	// rec1 keeps working after rec2 unregistered.
	rec1.RecordRequest("GET", "u2.example.com", 200, time.Millisecond, nil)
	if got := testutil.ToFloat64(rec1.(*prometheusRecorder).
		requestsTotal.WithLabelValues("GET", "u2.example.com", "200")); got != 1 {
		t.Errorf("requests_total after rec2.Unregister = %v, want 1", got)
	}
}

func TestUnregisterIgnoredByRegisterer(t *testing.T) {
	inner := prometheus.NewRegistry()
	rec := NewRecorder(noUnregister{inner})
	rec.RecordRequest("GET", "ro.example.com", 200, time.Millisecond, nil)

	// The registerer ignores Unregister: the call must not panic and the
	// collectors stay registered in the underlying registry.
	rec.(*prometheusRecorder).Unregister()

	if !gatheredNames(t, inner)["resty_http_client_requests_total"] {
		t.Error("metric must stay registered when the registerer ignores Unregister")
	}
}

func TestNoopOnRegisterError(t *testing.T) {
	reg := errorRegisterer{err: errors.New("registry disabled")}
	rec := NewRecorder(reg) // Must not panic; degrades to a no-op recorder.
	pr := rec.(*prometheusRecorder)

	if pr.requestsTotal != nil || pr.requestDuration != nil ||
		pr.retriesTotal != nil || pr.activeRequests != nil {
		t.Error("collectors must degrade to nil on registration error")
	}
	if pr.ownedRequests || pr.ownedDuration || pr.ownedRetries || pr.ownedActive {
		t.Error("ownership must be false on registration error")
	}

	// Every record method is a safe no-op; Unregister is a no-op as well
	// because no collector is owned.
	rec.RecordRequest("GET", "x.example.com", 200, time.Millisecond, nil)
	rec.RecordRetry("GET", "x.example.com", 1)
	rec.RecordActiveRequests("GET", "x.example.com", 1)
	rec.RecordActiveRequests("GET", "x.example.com", -1)
	pr.Unregister()
}
