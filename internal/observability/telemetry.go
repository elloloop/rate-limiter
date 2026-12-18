package observability

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.34.0"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

const (
	// InstrumentationScope names loggers, tracers, and meters created by rate-limiter.
	InstrumentationScope = "github.com/elloloop/rate-limiter"

	defaultErrorThrottle = time.Minute
	defaultFlushTimeout  = 5 * time.Second
)

// SetupOptions controls logger formatting and testing hooks for Setup.
type SetupOptions struct {
	Level        slog.Level
	Version      string
	StdoutWriter io.Writer
	ErrorWindow  time.Duration
}

// Telemetry holds active OpenTelemetry providers, the root JSON logger, and
// bounded shutdown logic.
type Telemetry struct {
	Logger         *slog.Logger
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Enabled        bool

	shutdowns []func(context.Context) error
}

// Setup parses OTEL_* settings, builds the root stdout JSON logger, and enables
// OTLP trace, metric, and log export when configured.
func Setup(ctx context.Context, opts SetupOptions) (*Telemetry, error) {
	cfg, err := LoadFromEnv()
	if err != nil {
		return nil, err
	}

	out := opts.StdoutWriter
	if out == nil {
		out = os.Stdout
	}
	baseHandler := slog.NewJSONHandler(out, &slog.HandlerOptions{Level: opts.Level})
	baseLogger := slog.New(baseHandler)

	window := opts.ErrorWindow
	if window <= 0 {
		window = defaultErrorThrottle
	}
	reporter := newErrorReporter(baseLogger, window, time.Now)
	otel.SetErrorHandler(reporter)

	tel := &Telemetry{
		Logger:         baseLogger,
		TracerProvider: tracenoop.NewTracerProvider(),
		MeterProvider:  metricnoop.NewMeterProvider(),
		Enabled:        cfg.AnyEnabled(),
	}
	if !cfg.AnyEnabled() {
		return tel, nil
	}

	res := buildResource(ctx, cfg.ServiceName, opts.Version)
	logHandler, err := tel.initSignals(ctx, cfg, res, baseHandler)
	if err != nil {
		_ = tel.Shutdown(ctx)
		return nil, err
	}

	tel.Logger = slog.New(logHandler)
	reporter.setLogger(slog.New(baseHandler))
	return tel, nil
}

func (t *Telemetry) initSignals(ctx context.Context, cfg Config, res *resource.Resource, baseHandler slog.Handler) (slog.Handler, error) {
	if cfg.Traces.Enabled {
		sampler, _ := cfg.BuildSampler()
		exp, err := newTraceExporter(ctx, cfg.Traces)
		if err != nil {
			return nil, err
		}
		tp := sdktrace.NewTracerProvider(
			sdktrace.WithBatcher(exp),
			sdktrace.WithSampler(sampler),
			sdktrace.WithResource(res),
		)
		t.TracerProvider = tp
		t.shutdowns = append(t.shutdowns, tp.Shutdown)
	}
	if cfg.Metrics.Enabled {
		exp, err := newMetricExporter(ctx, cfg.Metrics)
		if err != nil {
			return nil, err
		}
		mp := sdkmetric.NewMeterProvider(
			sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exp)),
			sdkmetric.WithResource(res),
		)
		t.MeterProvider = mp
		t.shutdowns = append(t.shutdowns, mp.Shutdown)
	}
	if cfg.Logs.Enabled {
		exp, err := newLogExporter(ctx, cfg.Logs)
		if err != nil {
			return nil, err
		}
		lp := sdklog.NewLoggerProvider(
			sdklog.WithProcessor(sdklog.NewBatchProcessor(exp)),
			sdklog.WithResource(res),
		)
		t.shutdowns = append(t.shutdowns, lp.Shutdown)
		return newFanoutHandler(baseHandler, otelslog.NewHandler(InstrumentationScope, otelslog.WithLoggerProvider(lp))), nil
	}
	return baseHandler, nil
}

// Shutdown flushes and shuts down enabled OTel providers within a bounded deadline.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	if t == nil || len(t.shutdowns) == 0 {
		return nil
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultFlushTimeout)
		defer cancel()
	}
	var errs []error
	for i := len(t.shutdowns) - 1; i >= 0; i-- {
		if err := t.shutdowns[i](ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func buildResource(ctx context.Context, serviceName, version string) *resource.Resource {
	attrs := []resource.Option{
		resource.WithAttributes(semconv.ServiceName(serviceName)),
	}
	if version != "" {
		attrs = append(attrs, resource.WithAttributes(semconv.ServiceVersion(version)))
	}
	res, _ := resource.New(ctx, attrs...)
	return res
}

func httpEndpointURL(sc SignalConfig, signalSuffix string) string {
	if !sc.FromBase {
		return sc.Endpoint
	}
	u, _ := url.Parse(sc.Endpoint)
	u.Path = path.Join(u.Path, signalSuffix)
	return u.String()
}

var (
	newTraceExporter  = defaultNewTraceExporter
	newMetricExporter = defaultNewMetricExporter
	newLogExporter    = defaultNewLogExporter
)

func defaultNewTraceExporter(ctx context.Context, sc SignalConfig) (sdktrace.SpanExporter, error) {
	if sc.Protocol == ProtocolGRPC {
		opts := []otlptracegrpc.Option{otlptracegrpc.WithEndpointURL(sc.Endpoint)}
		if strings.HasPrefix(strings.ToLower(sc.Endpoint), "http://") {
			opts = append(opts, otlptracegrpc.WithInsecure())
		}
		return otlptracegrpc.New(ctx, opts...)
	}
	return otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(httpEndpointURL(sc, "/v1/traces")))
}

func defaultNewMetricExporter(ctx context.Context, sc SignalConfig) (sdkmetric.Exporter, error) {
	if sc.Protocol == ProtocolGRPC {
		opts := []otlpmetricgrpc.Option{otlpmetricgrpc.WithEndpointURL(sc.Endpoint)}
		if strings.HasPrefix(strings.ToLower(sc.Endpoint), "http://") {
			opts = append(opts, otlpmetricgrpc.WithInsecure())
		}
		return otlpmetricgrpc.New(ctx, opts...)
	}
	return otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(httpEndpointURL(sc, "/v1/metrics")))
}

func defaultNewLogExporter(ctx context.Context, sc SignalConfig) (sdklog.Exporter, error) {
	if sc.Protocol == ProtocolGRPC {
		opts := []otlploggrpc.Option{otlploggrpc.WithEndpointURL(sc.Endpoint)}
		if strings.HasPrefix(strings.ToLower(sc.Endpoint), "http://") {
			opts = append(opts, otlploggrpc.WithInsecure())
		}
		return otlploggrpc.New(ctx, opts...)
	}
	return otlploghttp.New(ctx, otlploghttp.WithEndpointURL(httpEndpointURL(sc, "/v1/logs")))
}

type errorReporter struct {
	mu     sync.Mutex
	logger *slog.Logger
	window time.Duration
	lastAt time.Time
	now    func() time.Time
}

func newErrorReporter(logger *slog.Logger, window time.Duration, now func() time.Time) *errorReporter {
	return &errorReporter{
		logger: logger,
		window: window,
		now:    now,
	}
}

func (r *errorReporter) setLogger(logger *slog.Logger) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logger = logger
}

// Handle implements otel.ErrorHandler and rate-limits error reports to at most
// one log line per configured window so dead collectors cannot flood logs.
func (r *errorReporter) Handle(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	now := r.now()
	if !r.lastAt.IsZero() && now.Sub(r.lastAt) < r.window {
		r.mu.Unlock()
		return
	}
	r.lastAt = now
	logger := r.logger
	r.mu.Unlock()

	logger.Warn("otel exporter error", "cause", err.Error())
}

type fanoutHandler struct {
	handlers []slog.Handler
}

func newFanoutHandler(handlers ...slog.Handler) slog.Handler {
	return &fanoutHandler{handlers: handlers}
}

func (f *fanoutHandler) Enabled(ctx context.Context, level slog.Level) bool {
	for _, h := range f.handlers {
		if h.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (f *fanoutHandler) Handle(ctx context.Context, r slog.Record) error {
	var errs []error
	for _, h := range f.handlers {
		if h.Enabled(ctx, r.Level) {
			if err := h.Handle(ctx, r.Clone()); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (f *fanoutHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Handler, len(f.handlers))
	for i, h := range f.handlers {
		next[i] = h.WithAttrs(attrs)
	}
	return &fanoutHandler{handlers: next}
}

func (f *fanoutHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return f
	}
	next := make([]slog.Handler, len(f.handlers))
	for i, h := range f.handlers {
		next[i] = h.WithGroup(name)
	}
	return &fanoutHandler{handlers: next}
}
