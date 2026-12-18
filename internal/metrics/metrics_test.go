package metrics

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestHandlerExposesDocumentedMetrics(t *testing.T) {
	m := New(nil)
	m.Observe("Consume", "workspace.email.recipients", "workspace", true, "DECISION_REASON_ALLOWED", time.Now().Add(-25*time.Millisecond))
	m.Denial("workspace.email.recipients", "workspace", "user_daily")
	m.RedisError()
	m.IdempotencyHit()
	m.ReservationInc()
	m.ReservationInc()
	m.ReservationDec()
	m.ReservationsExpired(2)
	m.LeaseInc()
	m.LeaseInc()
	m.LeaseDec()
	m.Overage()

	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)

	body := rec.Body.String()
	for _, want := range []string{
		`quota_requests_total{action="workspace.email.recipients",allowed="true",product="workspace",reason="DECISION_REASON_ALLOWED",rpc="Consume"} 1`,
		`quota_request_duration_ms_bucket{action="workspace.email.recipients",product="workspace",rpc="Consume"`,
		`quota_denials_total{action="workspace.email.recipients",limit_id="user_daily",product="workspace"} 1`,
		`quota_redis_errors_total 1`,
		`quota_idempotency_hits_total 1`,
		`quota_reservations_active 1`,
		`quota_reservations_expired_total 2`,
		`quota_leases_active 1`,
		`quota_overages_total 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q\n%s", want, body)
		}
	}
}

func TestHandlerUnavailableWithHostRegisterer(t *testing.T) {
	m := New(prometheus.NewRegistry())

	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
	if !strings.Contains(rec.Body.String(), "host-supplied prometheus.Registerer") {
		t.Fatalf("unexpected body: %q", rec.Body.String())
	}
}

func TestServeExitsWhenContextCanceled(t *testing.T) {
	m := New(nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	errs := make(chan error, 1)
	go func() {
		errs <- m.Serve(ctx, addr)
	}()

	waitForMetrics(t, "http://"+addr+"/metrics")
	cancel()

	select {
	case err := <-errs:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not exit after context cancellation")
	}
}

func TestServeReturnsListenErrors(t *testing.T) {
	m := New(nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := m.Serve(ctx, "127.0.0.1:notaport")
	if err == nil {
		t.Fatal("expected invalid bind address to fail")
	}
}

func waitForMetrics(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url) //nolint:gosec,noctx // local test readiness probe
		if err == nil {
			_ = resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("metrics server did not start at %s", url)
}

func TestNewWithMeterPushesOTelMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	m := NewWithMeter(prometheus.NewRegistry(), mp)
	ctx := context.Background()
	m.Observe("Consume", "workspace.email.recipients", "workspace", true, "DECISION_REASON_ALLOWED", time.Now().Add(-15*time.Millisecond))
	m.ObserveContext(ctx, "Consume", "workspace.email.recipients", "workspace", false, "DECISION_REASON_LIMIT_EXCEEDED", time.Now().Add(-10*time.Millisecond))
	m.Denial("workspace.email.recipients", "workspace", "user_daily")
	m.DenialContext(ctx, "workspace.email.recipients", "workspace", "user_daily")
	m.RedisError()
	m.RedisErrorContext(ctx)
	m.IdempotencyHit()
	m.IdempotencyHitContext(ctx)
	m.ReservationInc()
	m.ReservationIncContext(ctx)
	m.ReservationDec()
	m.ReservationDecContext(ctx)
	m.ReservationsExpired(2)
	m.ReservationsExpiredContext(ctx, 1)
	m.LeaseInc()
	m.LeaseIncContext(ctx)
	m.LeaseDec()
	m.LeaseDecContext(ctx)
	m.Overage()
	m.OverageContext(ctx)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	seen := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, item := range sm.Metrics {
			seen[item.Name] = true
		}
	}
	for _, want := range []string{
		"quota_requests_total",
		"quota_request_duration_ms",
		"quota_denials_total",
		"quota_redis_errors_total",
		"quota_idempotency_hits_total",
		"quota_reservations_active",
		"quota_reservations_expired_total",
		"quota_leases_active",
		"quota_overages_total",
	} {
		if !seen[want] {
			t.Fatalf("OTel metrics missing %q (saw %+v)", want, seen)
		}
	}
}

type failingMeterProvider struct{ metricnoop.MeterProvider }

func (failingMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return failingMeter{}
}

type failingMeter struct{ metricnoop.Meter }

func (failingMeter) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return nil, errors.New("counter error")
}

func (failingMeter) Float64Counter(string, ...metric.Float64CounterOption) (metric.Float64Counter, error) {
	return nil, errors.New("float counter error")
}

func (failingMeter) Int64UpDownCounter(string, ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	return nil, errors.New("updown error")
}

func (failingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errors.New("histogram error")
}

func TestNewWithMeterHandlesInstrumentErrors(t *testing.T) {
	m := NewWithMeter(prometheus.NewRegistry(), failingMeterProvider{})
	if m == nil {
		t.Fatal("NewWithMeter returned nil")
	}
}
