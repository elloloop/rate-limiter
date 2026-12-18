package metrics

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
)

type Metrics struct {
	requests        *prometheus.CounterVec
	duration        *prometheus.HistogramVec
	denials         *prometheus.CounterVec
	redisErrors     prometheus.Counter
	idempotencyHits prometheus.Counter
	reservations    prometheus.Gauge
	resExpired      prometheus.Counter
	leases          prometheus.Gauge
	overages        prometheus.Counter
	eventEmitErrors prometheus.Counter
	registry        *prometheus.Registry

	otelRequests            metric.Int64Counter
	otelRequestDuration     metric.Float64Histogram
	otelDenials             metric.Int64Counter
	otelRedisErrors         metric.Int64Counter
	otelIdempotencyHits     metric.Int64Counter
	otelReservations        metric.Int64UpDownCounter
	otelReservationsExpired metric.Float64Counter
	otelLeases              metric.Int64UpDownCounter
	otelOverages            metric.Int64Counter
	otelEventEmitErrors     metric.Int64Counter
}

const otelInstrumentationScope = "github.com/elloloop/rate-limiter"

// New registers the quota service's metrics. When reg is nil a
// private *prometheus.Registry is created and used as both the
// register-target and the scrape-source for Handler / Serve — that
// is the container path. When reg is supplied (the embedded path),
// the metrics are registered into the host registry and the
// Handler / Serve helpers are not available because the host owns
// scrape.
func New(reg prometheus.Registerer) *Metrics {
	return NewWithMeter(reg, nil)
}

// NewWithMeter registers the quota service's Prometheus metrics onto reg and
// initializes matching OpenTelemetry instruments on mp (or a no-op provider
// when mp is nil).
func NewWithMeter(reg prometheus.Registerer, mp metric.MeterProvider) *Metrics {
	var private *prometheus.Registry
	register := reg
	if register == nil {
		private = prometheus.NewRegistry()
		register = private
	}
	m := &Metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quota_requests_total",
			Help: "Total quota RPC requests.",
		}, []string{"rpc", "action", "product", "allowed", "reason"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "quota_request_duration_ms",
			Help:    "Quota RPC duration in milliseconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"rpc", "action", "product"}),
		denials: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quota_denials_total",
			Help: "Quota denials by action, product, and limit.",
		}, []string{"action", "product", "limit_id"}),
		redisErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "quota_redis_errors_total",
			Help: "Redis operation errors.",
		}),
		idempotencyHits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "quota_idempotency_hits_total",
			Help: "Idempotent request replays served from Redis.",
		}),
		reservations: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "quota_reservations_active",
			Help: "Active reservations created by this process.",
		}),
		resExpired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "quota_reservations_expired_total",
			Help: "Expired reservation count observed by this process.",
		}),
		leases: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "quota_leases_active",
			Help: "Active leases created by this process.",
		}),
		overages: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "quota_overages_total",
			Help: "Reservation finalization overages.",
		}),
		eventEmitErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "quota_event_emit_errors_total",
			Help: "Asynchronous event emission errors.",
		}),
		registry: private,
	}
	register.MustRegister(
		m.requests,
		m.duration,
		m.denials,
		m.redisErrors,
		m.idempotencyHits,
		m.reservations,
		m.resExpired,
		m.leases,
		m.overages,
		m.eventEmitErrors,
	)
	m.initOTel(mp)
	return m
}

func (m *Metrics) initOTel(mp metric.MeterProvider) {
	if mp == nil {
		mp = metricnoop.NewMeterProvider()
	}
	meter := mp.Meter(otelInstrumentationScope)
	m.otelRequests = newInt64Counter(meter, "quota_requests_total", "Total quota requests handled.")
	m.otelRequestDuration = newFloat64Histogram(meter, "quota_request_duration_ms", "Duration of quota requests in milliseconds.")
	m.otelDenials = newInt64Counter(meter, "quota_denials_total", "Total quota limit denials.")
	m.otelRedisErrors = newInt64Counter(meter, "quota_redis_errors_total", "Total Redis backend errors.")
	m.otelIdempotencyHits = newInt64Counter(meter, "quota_idempotency_hits_total", "Total idempotent cached responses returned.")
	m.otelReservations = newInt64UpDownCounter(meter, "quota_reservations_active", "Active quota reservations.")
	m.otelReservationsExpired = newFloat64Counter(meter, "quota_reservations_expired_total", "Total expired quota reservations.")
	m.otelLeases = newInt64UpDownCounter(meter, "quota_leases_active", "Active quota leases.")
	m.otelOverages = newInt64Counter(meter, "quota_overages_total", "Total reservation overage commits.")
	m.otelEventEmitErrors = newInt64Counter(meter, "quota_event_emit_errors_total", "Total quota event emission errors.")
}

func newInt64Counter(meter metric.Meter, name, desc string) metric.Int64Counter {
	c, err := meter.Int64Counter(name, metric.WithDescription(desc))
	if err != nil {
		otel.Handle(err)
	}
	return c
}

func newFloat64Counter(meter metric.Meter, name, desc string) metric.Float64Counter {
	c, err := meter.Float64Counter(name, metric.WithDescription(desc))
	if err != nil {
		otel.Handle(err)
	}
	return c
}

func newInt64UpDownCounter(meter metric.Meter, name, desc string) metric.Int64UpDownCounter {
	c, err := meter.Int64UpDownCounter(name, metric.WithDescription(desc))
	if err != nil {
		otel.Handle(err)
	}
	return c
}

func newFloat64Histogram(meter metric.Meter, name, desc string) metric.Float64Histogram {
	h, err := meter.Float64Histogram(name, metric.WithDescription(desc), metric.WithUnit("ms"))
	if err != nil {
		otel.Handle(err)
	}
	return h
}

func (m *Metrics) Observe(rpc, action, product string, allowed bool, reason string, start time.Time) {
	m.ObserveContext(context.Background(), rpc, action, product, allowed, reason, start)
}

func (m *Metrics) ObserveContext(ctx context.Context, rpc, action, product string, allowed bool, reason string, start time.Time) {
	allowedLabel := "false"
	if allowed {
		allowedLabel = "true"
	}
	durMs := float64(time.Since(start).Microseconds()) / 1000.0
	m.requests.WithLabelValues(rpc, action, product, allowedLabel, reason).Inc()
	m.duration.WithLabelValues(rpc, action, product).Observe(durMs)

	m.otelRequests.Add(ctx, 1, metric.WithAttributes(
		attribute.String("rpc", rpc),
		attribute.String("action", action),
		attribute.String("product", product),
		attribute.String("allowed", allowedLabel),
		attribute.String("reason", reason),
	))
	m.otelRequestDuration.Record(ctx, durMs, metric.WithAttributes(
		attribute.String("rpc", rpc),
		attribute.String("action", action),
		attribute.String("product", product),
	))
}

func (m *Metrics) Denial(action, product, limitID string) {
	m.DenialContext(context.Background(), action, product, limitID)
}

func (m *Metrics) DenialContext(ctx context.Context, action, product, limitID string) {
	m.denials.WithLabelValues(action, product, limitID).Inc()
	m.otelDenials.Add(ctx, 1, metric.WithAttributes(
		attribute.String("action", action),
		attribute.String("product", product),
		attribute.String("limit_id", limitID),
	))
}

func (m *Metrics) RedisError() {
	m.RedisErrorContext(context.Background())
}

func (m *Metrics) RedisErrorContext(ctx context.Context) {
	m.redisErrors.Inc()
	m.otelRedisErrors.Add(ctx, 1)
}

func (m *Metrics) IdempotencyHit() {
	m.IdempotencyHitContext(context.Background())
}

func (m *Metrics) IdempotencyHitContext(ctx context.Context) {
	m.idempotencyHits.Inc()
	m.otelIdempotencyHits.Add(ctx, 1)
}

func (m *Metrics) ReservationInc() {
	m.ReservationIncContext(context.Background())
}

func (m *Metrics) ReservationIncContext(ctx context.Context) {
	m.reservations.Inc()
	m.otelReservations.Add(ctx, 1)
}

func (m *Metrics) ReservationDec() {
	m.ReservationDecContext(context.Background())
}

func (m *Metrics) ReservationDecContext(ctx context.Context) {
	m.reservations.Dec()
	m.otelReservations.Add(ctx, -1)
}

func (m *Metrics) LeaseInc() {
	m.LeaseIncContext(context.Background())
}

func (m *Metrics) LeaseIncContext(ctx context.Context) {
	m.leases.Inc()
	m.otelLeases.Add(ctx, 1)
}

func (m *Metrics) LeaseDec() {
	m.LeaseDecContext(context.Background())
}

func (m *Metrics) LeaseDecContext(ctx context.Context) {
	m.leases.Dec()
	m.otelLeases.Add(ctx, -1)
}

func (m *Metrics) Overage() {
	m.OverageContext(context.Background())
}

func (m *Metrics) OverageContext(ctx context.Context) {
	m.overages.Inc()
	m.otelOverages.Add(ctx, 1)
}

func (m *Metrics) ReservationsExpired(count float64) {
	m.ReservationsExpiredContext(context.Background(), count)
}

func (m *Metrics) ReservationsExpiredContext(ctx context.Context, count float64) {
	m.resExpired.Add(count)
	m.otelReservationsExpired.Add(ctx, count)
}

// Handler exposes the private metrics registry over HTTP. It is
// only usable when New was called with a nil registerer (the
// container path); embedded consumers register into their own
// registry and serve scrape themselves.
func (m *Metrics) Handler() http.Handler {
	if m.registry == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "metrics handler is unavailable: a host-supplied prometheus.Registerer is in use", http.StatusNotFound)
		})
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) Serve(ctx context.Context, bindAddr string) error {
	server := &http.Server{
		Addr:              bindAddr,
		Handler:           m.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { //nolint:gosec // shutdown runs after ctx is canceled and must use a fresh context
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx) //nolint:contextcheck // deliberate: ctx is already canceled, shutdown needs a fresh context
	}()
	err := server.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
