package ratelimiterserver

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	quotav1 "github.com/elloloop/rate-limiter/gen/quota/v1"
	"github.com/elloloop/rate-limiter/internal/events"
	"github.com/elloloop/rate-limiter/internal/observability"
	"github.com/elloloop/rate-limiter/ratelimiterserver/backend"
)

func tracerFromProvider(tp trace.TracerProvider) trace.Tracer {
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	return tp.Tracer(observability.InstrumentationScope)
}

func wrapBackendWithTracer(b backend.Backend, tp trace.TracerProvider) backend.Backend {
	return &tracedBackend{
		next:   b,
		tracer: tracerFromProvider(tp),
	}
}

func wrapEventSinkWithTracer(s EventSink, tp trace.TracerProvider) EventSink {
	if s == nil {
		return nil
	}
	return &tracedEventSink{
		next:   s,
		tracer: tracerFromProvider(tp),
	}
}

func endBackendSpan(sp trace.Span, err error) {
	if err != nil && !errors.Is(err, backend.ErrNotFound) {
		sp.RecordError(err)
		sp.SetStatus(otelcodes.Error, err.Error())
	}
	sp.End()
}

func decisionRefusalReason(d *quotav1.Decision) string {
	if d == nil || d.GetAllowed() {
		return ""
	}
	r := d.GetReason()
	if r == quotav1.DecisionReason_DECISION_REASON_UNSPECIFIED {
		return "rate_limited"
	}
	return strings.TrimPrefix(strings.ToLower(r.String()), "decision_reason_")
}

type tracedEventSink struct {
	next   EventSink
	tracer trace.Tracer
}

func (s *tracedEventSink) Emit(ctx context.Context, event events.Event) {
	ctx, sp := s.tracer.Start(ctx, "events.Emit",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("quota.event_type", event.EventType)),
	)
	s.next.Emit(ctx, event)
	sp.End()
}

func (s *tracedEventSink) Close() error {
	return s.next.Close()
}

type tracedBackend struct {
	next   backend.Backend
	tracer trace.Tracer
}

func (b *tracedBackend) startRedis(ctx context.Context, op string) (context.Context, trace.Span) {
	return b.tracer.Start(ctx, "redis."+op,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("db.system.name", "redis"),
			attribute.String("db.operation.name", op),
		),
	)
}

func (b *tracedBackend) Close() error { return b.next.Close() }

func (b *tracedBackend) Ping(ctx context.Context) error {
	ctx, sp := b.startRedis(ctx, "Ping")
	err := b.next.Ping(ctx)
	endBackendSpan(sp, err)
	return err
}

func (b *tracedBackend) ScriptsLoaded(ctx context.Context) (bool, error) {
	ctx, sp := b.startRedis(ctx, "ScriptsLoaded")
	res, err := b.next.ScriptsLoaded(ctx)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) LoadScripts(ctx context.Context) error {
	ctx, sp := b.startRedis(ctx, "LoadScripts")
	err := b.next.LoadScripts(ctx)
	endBackendSpan(sp, err)
	return err
}

func (b *tracedBackend) Consume(ctx context.Context, idemKey string, now time.Time, ops []backend.LimitOp, dryRun bool, decisionID string) (backend.DecisionResult, error) {
	ctx, sp := b.startRedis(ctx, "Consume")
	res, err := b.next.Consume(ctx, idemKey, now, ops, dryRun, decisionID)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) Reserve(ctx context.Context, idemKey string, now time.Time, ops []backend.LimitOp, dryRun bool, reservationKey, reservationExpiryIndexKey string, reservation *quotav1.Reservation, decisionID string) (backend.DecisionResult, error) {
	ctx, sp := b.startRedis(ctx, "Reserve")
	res, err := b.next.Reserve(ctx, idemKey, now, ops, dryRun, reservationKey, reservationExpiryIndexKey, reservation, decisionID)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) IncrementReservation(ctx context.Context, idemKey, reservationKey, reservationExpiryIndexKey string, deltaCost int64, now time.Time, decisionID string) (backend.IncrementReservationResult, error) {
	ctx, sp := b.startRedis(ctx, "IncrementReservation")
	res, err := b.next.IncrementReservation(ctx, idemKey, reservationKey, reservationExpiryIndexKey, deltaCost, now, decisionID)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) FinalizeReservation(ctx context.Context, idemKey, reservationKey, reservationExpiryIndexKey string, actualCost int64, now time.Time) (backend.FinalizeResult, error) {
	ctx, sp := b.startRedis(ctx, "FinalizeReservation")
	res, err := b.next.FinalizeReservation(ctx, idemKey, reservationKey, reservationExpiryIndexKey, actualCost, now)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) ReleaseReservation(ctx context.Context, idemKey, reservationKey, reservationExpiryIndexKey string, now time.Time) (backend.ReleaseReservationResult, error) {
	ctx, sp := b.startRedis(ctx, "ReleaseReservation")
	res, err := b.next.ReleaseReservation(ctx, idemKey, reservationKey, reservationExpiryIndexKey, now)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) ExpireReservations(ctx context.Context, reservationExpiryIndexKey string, now time.Time, batchSize int64) (backend.ExpireReservationsResult, error) {
	ctx, sp := b.startRedis(ctx, "ExpireReservations")
	res, err := b.next.ExpireReservations(ctx, reservationExpiryIndexKey, now, batchSize)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) AcquireLease(ctx context.Context, idemKey, leaseKey string, lease *quotav1.Lease, leaseTTL time.Duration, ops []backend.LimitOp, dryRun bool, decisionID string) (backend.DecisionResult, error) {
	ctx, sp := b.startRedis(ctx, "AcquireLease")
	res, err := b.next.AcquireLease(ctx, idemKey, leaseKey, lease, leaseTTL, ops, dryRun, decisionID)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) RenewLease(ctx context.Context, idemKey, leaseKey, leaseID string, extendTTL time.Duration, now time.Time) (backend.LeaseResult, error) {
	ctx, sp := b.startRedis(ctx, "RenewLease")
	res, err := b.next.RenewLease(ctx, idemKey, leaseKey, leaseID, extendTTL, now)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) ReleaseLease(ctx context.Context, idemKey, leaseKey, leaseID string) (backend.LeaseResult, error) {
	ctx, sp := b.startRedis(ctx, "ReleaseLease")
	res, err := b.next.ReleaseLease(ctx, idemKey, leaseKey, leaseID)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) GetReservation(ctx context.Context, key string) (*quotav1.Reservation, error) {
	ctx, sp := b.startRedis(ctx, "GetReservation")
	res, err := b.next.GetReservation(ctx, key)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) GetLease(ctx context.Context, key string) (*quotav1.Lease, error) {
	ctx, sp := b.startRedis(ctx, "GetLease")
	res, err := b.next.GetLease(ctx, key)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) CounterValue(ctx context.Context, key string) (int64, error) {
	ctx, sp := b.startRedis(ctx, "CounterValue")
	res, err := b.next.CounterValue(ctx, key)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) BucketState(ctx context.Context, key string) (backend.BucketState, error) {
	ctx, sp := b.startRedis(ctx, "BucketState")
	res, err := b.next.BucketState(ctx, key)
	endBackendSpan(sp, err)
	return res, err
}

func (b *tracedBackend) GCRAValue(ctx context.Context, key string) (float64, bool, error) {
	ctx, sp := b.startRedis(ctx, "GCRAValue")
	v, ok, err := b.next.GCRAValue(ctx, key)
	endBackendSpan(sp, err)
	return v, ok, err
}

func (b *tracedBackend) ConcurrencyCount(ctx context.Context, key string, now time.Time) (int64, error) {
	ctx, sp := b.startRedis(ctx, "ConcurrencyCount")
	res, err := b.next.ConcurrencyCount(ctx, key, now)
	endBackendSpan(sp, err)
	return res, err
}
