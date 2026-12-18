package ratelimiterserver

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	quotav1 "github.com/elloloop/rate-limiter/gen/quota/v1"
	"github.com/elloloop/rate-limiter/internal/events"
	"github.com/elloloop/rate-limiter/ratelimiterserver/backend"
)

type spyBackendAll struct {
	err error
}

func (b *spyBackendAll) Close() error               { return b.err }
func (b *spyBackendAll) Ping(context.Context) error { return b.err }
func (b *spyBackendAll) ScriptsLoaded(context.Context) (bool, error) {
	return true, b.err
}
func (b *spyBackendAll) LoadScripts(context.Context) error { return b.err }
func (b *spyBackendAll) Consume(context.Context, string, time.Time, []backend.LimitOp, bool, string) (backend.DecisionResult, error) {
	return backend.DecisionResult{}, b.err
}

func (b *spyBackendAll) Reserve(context.Context, string, time.Time, []backend.LimitOp, bool, string, string, *quotav1.Reservation, string) (backend.DecisionResult, error) {
	return backend.DecisionResult{}, b.err
}

func (b *spyBackendAll) IncrementReservation(context.Context, string, string, string, int64, time.Time, string) (backend.IncrementReservationResult, error) {
	return backend.IncrementReservationResult{}, b.err
}

func (b *spyBackendAll) FinalizeReservation(context.Context, string, string, string, int64, time.Time) (backend.FinalizeResult, error) {
	return backend.FinalizeResult{}, b.err
}

func (b *spyBackendAll) ReleaseReservation(context.Context, string, string, string, time.Time) (backend.ReleaseReservationResult, error) {
	return backend.ReleaseReservationResult{}, b.err
}

func (b *spyBackendAll) ExpireReservations(context.Context, string, time.Time, int64) (backend.ExpireReservationsResult, error) {
	return backend.ExpireReservationsResult{}, b.err
}

func (b *spyBackendAll) AcquireLease(context.Context, string, string, *quotav1.Lease, time.Duration, []backend.LimitOp, bool, string) (backend.DecisionResult, error) {
	return backend.DecisionResult{}, b.err
}

func (b *spyBackendAll) RenewLease(context.Context, string, string, string, time.Duration, time.Time) (backend.LeaseResult, error) {
	return backend.LeaseResult{}, b.err
}

func (b *spyBackendAll) ReleaseLease(context.Context, string, string, string) (backend.LeaseResult, error) {
	return backend.LeaseResult{}, b.err
}

func (b *spyBackendAll) GetReservation(context.Context, string) (*quotav1.Reservation, error) {
	return nil, b.err
}

func (b *spyBackendAll) GetLease(context.Context, string) (*quotav1.Lease, error) {
	return nil, b.err
}

func (b *spyBackendAll) CounterValue(context.Context, string) (int64, error) {
	return 1, b.err
}

func (b *spyBackendAll) BucketState(context.Context, string) (backend.BucketState, error) {
	return backend.BucketState{}, b.err
}

func (b *spyBackendAll) GCRAValue(context.Context, string) (float64, bool, error) {
	return 0, false, b.err
}

func (b *spyBackendAll) ConcurrencyCount(context.Context, string, time.Time) (int64, error) {
	return 0, b.err
}

func TestTracedBackendAndSinkAndRefusalMapping(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	sb := &spyBackendAll{}
	tb := wrapBackendWithTracer(sb, tp)
	ctx := context.Background()

	_ = tb.Ping(ctx)
	_, _ = tb.ScriptsLoaded(ctx)
	_ = tb.LoadScripts(ctx)
	_, _ = tb.Consume(ctx, "k", time.Now(), nil, false, "d")
	_, _ = tb.Reserve(ctx, "k", time.Now(), nil, false, "r", "idx", nil, "d")
	_, _ = tb.IncrementReservation(ctx, "k", "r", "idx", 1, time.Now(), "d")
	_, _ = tb.FinalizeReservation(ctx, "k", "r", "idx", 1, time.Now())
	_, _ = tb.ReleaseReservation(ctx, "k", "r", "idx", time.Now())
	_, _ = tb.ExpireReservations(ctx, "idx", time.Now(), 1)
	_, _ = tb.AcquireLease(ctx, "k", "l", nil, time.Second, nil, false, "d")
	_, _ = tb.RenewLease(ctx, "k", "l", "id", time.Second, time.Now())
	_, _ = tb.ReleaseLease(ctx, "k", "l", "id")
	sb.err = errors.New("redis down")
	_, _ = tb.GetReservation(ctx, "r")
	_, _ = tb.GetLease(ctx, "l")
	_, _ = tb.CounterValue(ctx, "c")
	_, _ = tb.BucketState(ctx, "b")
	_, _, _ = tb.GCRAValue(ctx, "g")
	_, _ = tb.ConcurrencyCount(ctx, "cc", time.Now())
	_ = tb.Close()

	sink := &captureSink{}
	ts := wrapEventSinkWithTracer(sink, tp)
	ts.Emit(ctx, events.Event{EventType: "quota.consumed"})
	_ = ts.Close()

	_ = tp.ForceFlush(ctx)
	if len(sr.Ended()) != 19 {
		t.Fatalf("spans recorded = %d, want 19", len(sr.Ended()))
	}

	if got := decisionRefusalReason(nil); got != "" {
		t.Fatalf("nil reason = %q", got)
	}
	if got := decisionRefusalReason(&quotav1.Decision{Allowed: false, Reason: quotav1.DecisionReason_DECISION_REASON_UNSPECIFIED}); got != "rate_limited" {
		t.Fatalf("unspecified denied reason = %q", got)
	}
	if got := decisionRefusalReason(&quotav1.Decision{Allowed: false, Reason: quotav1.DecisionReason_DECISION_REASON_LIMIT_EXCEEDED}); got != "limit_exceeded" {
		t.Fatalf("limit exceeded reason = %q", got)
	}
}

func TestServerOptionsMeterProviderPushesMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	svc, err := New(Options{
		Product:       "acme",
		Environment:   "test",
		Backend:       &spyBackendAll{},
		Metrics:       prometheus.NewRegistry(),
		MeterProvider: mp,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	svc.recordMetrics(context.Background(), "Consume", "api.call", &quotav1.Decision{
		Allowed: true,
		Reason:  quotav1.DecisionReason_DECISION_REASON_ALLOWED,
	}, time.Now().Add(-5*time.Millisecond))

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(rm.ScopeMetrics) == 0 || len(rm.ScopeMetrics[0].Metrics) == 0 {
		t.Fatal("expected OTel metrics from Server.recordMetrics")
	}
}
