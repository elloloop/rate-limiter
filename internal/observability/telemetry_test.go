package observability

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestSetupDisabledByDefaultAndDefaultStdoutWriter(t *testing.T) {
	for _, k := range []string{
		"OTEL_EXPORTER_OTLP_ENDPOINT",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
		"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
	} {
		t.Setenv(k, "")
	}

	tel, err := Setup(context.Background(), SetupOptions{Level: slog.LevelInfo})
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if tel.Enabled {
		t.Fatal("Enabled = true, want false")
	}
	if err := tel.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	var out syncBuf
	tel2, err := Setup(context.Background(), SetupOptions{
		Level:        slog.LevelInfo,
		StdoutWriter: &out,
	})
	if err != nil {
		t.Fatalf("Setup with writer: %v", err)
	}
	tel2.Logger.Info("hello", "k", "v")
	if !strings.Contains(out.String(), `"msg":"hello"`) {
		t.Fatalf("stdout JSON = %q", out.String())
	}
}

func TestSetupHTTPGRPCAndTracesOnlyWithoutLogs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	t.Run("http protobuf all signals", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", srv.URL)
		t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")

		var out syncBuf
		tel, err := Setup(context.Background(), SetupOptions{
			Level:        slog.LevelDebug,
			Version:      "0.5.3",
			StdoutWriter: &out,
		})
		if err != nil {
			t.Fatalf("Setup: %v", err)
		}
		logger := tel.Logger.With("svc", "rate-limiter").WithGroup("req")
		logger.Info("request", "ok", true)
		logger.WithGroup("").Debug("empty group")

		if err := tel.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if !strings.Contains(out.String(), `"svc":"rate-limiter"`) {
			t.Fatalf("stdout missing attr: %q", out.String())
		}
	})

	t.Run("logs disabled falls back to base handler", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", srv.URL)
		t.Setenv("OTEL_LOGS_EXPORTER", "none")

		tel, err := Setup(context.Background(), SetupOptions{StdoutWriter: io.Discard})
		if err != nil {
			t.Fatalf("Setup traces+metrics only: %v", err)
		}
		_ = tel.Shutdown(context.Background())
	})

	t.Run("grpc setup", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317")
		t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")

		tel, err := Setup(context.Background(), SetupOptions{StdoutWriter: io.Discard})
		if err != nil {
			t.Fatalf("Setup grpc: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_ = tel.Shutdown(ctx)
	})

	t.Run("invalid env errors", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "ftp://bad.example.test")
		if _, err := Setup(context.Background(), SetupOptions{}); err == nil {
			t.Fatal("expected Setup error on invalid scheme")
		}
	})
}

func TestErrorReporterThrottlesToOncePerWindow(t *testing.T) {
	var out syncBuf
	logger := slog.New(slog.NewJSONHandler(&out, nil))
	now := time.Unix(1000, 0)
	rep := newErrorReporter(logger, time.Minute, func() time.Time { return now })

	rep.Handle(nil)
	rep.Handle(errors.New("collector down 1"))
	now = now.Add(30 * time.Second)
	rep.Handle(errors.New("collector down 2"))
	now = now.Add(31 * time.Second)
	rep.Handle(errors.New("collector down 3"))

	got := out.String()
	if strings.Contains(got, "collector down 2") {
		t.Fatalf("second error was not throttled: %q", got)
	}
	if !strings.Contains(got, "collector down 1") || !strings.Contains(got, "collector down 3") {
		t.Fatalf("expected 1st and 3rd errors, got %q", got)
	}
}

func TestSetupExporterInitErrorsAndFanoutAndShutdown(t *testing.T) {
	var nilTel *Telemetry
	if err := nilTel.Shutdown(context.Background()); err != nil {
		t.Fatalf("nil Shutdown = %v", err)
	}
	if got := httpEndpointURL(SignalConfig{Endpoint: "http://example.test:4318", FromBase: true}, "/v1/traces"); got != "http://example.test:4318/v1/traces" {
		t.Fatalf("httpEndpointURL = %q", got)
	}
	if got := httpEndpointURL(SignalConfig{Endpoint: "http://example.test:4318/custom", FromBase: false}, "/v1/traces"); got != "http://example.test:4318/custom" {
		t.Fatalf("httpEndpointURL non-base = %q", got)
	}

	errTel := &Telemetry{shutdowns: []func(context.Context) error{
		func(context.Context) error { return errors.New("flush failed") },
	}}
	if err := errTel.Shutdown(context.Background()); err == nil || !strings.Contains(err.Error(), "flush failed") {
		t.Fatalf("Shutdown err = %v", err)
	}

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318")

	t.Run("trace exporter init fails", func(t *testing.T) {
		orig := newTraceExporter
		newTraceExporter = func(context.Context, SignalConfig) (sdktrace.SpanExporter, error) {
			return nil, errors.New("trace init err")
		}
		t.Cleanup(func() { newTraceExporter = orig })
		if _, err := Setup(context.Background(), SetupOptions{StdoutWriter: io.Discard}); err == nil {
			t.Fatal("expected trace exporter error")
		}
	})

	t.Run("metric exporter init fails", func(t *testing.T) {
		orig := newMetricExporter
		newMetricExporter = func(context.Context, SignalConfig) (sdkmetric.Exporter, error) {
			return nil, errors.New("metric init err")
		}
		t.Cleanup(func() { newMetricExporter = orig })
		if _, err := Setup(context.Background(), SetupOptions{StdoutWriter: io.Discard}); err == nil {
			t.Fatal("expected metric exporter error")
		}
	})

	t.Run("log exporter init fails", func(t *testing.T) {
		orig := newLogExporter
		newLogExporter = func(context.Context, SignalConfig) (sdklog.Exporter, error) {
			return nil, errors.New("log init err")
		}
		t.Cleanup(func() { newLogExporter = orig })
		if _, err := Setup(context.Background(), SetupOptions{StdoutWriter: io.Discard}); err == nil {
			t.Fatal("expected log exporter error")
		}
	})

	t.Run("fanout handler error and level disabled and empty group", func(t *testing.T) {
		hErr := errSlogHandler{enabled: true, handleErr: errors.New("sink err")}
		hOff := errSlogHandler{enabled: false}
		fan := newFanoutHandler(hOff)
		if fan.Enabled(context.Background(), slog.LevelInfo) {
			t.Fatal("expected disabled when all child handlers disabled")
		}
		if fan.WithGroup("") != fan {
			t.Fatal("expected WithGroup empty string to return identical handler")
		}
		fanWithErr := newFanoutHandler(hErr)
		if err := fanWithErr.Handle(context.Background(), slog.NewRecord(time.Now(), slog.LevelInfo, "x", 0)); err == nil {
			t.Fatal("expected fanout error")
		}
	})
}

type errSlogHandler struct {
	enabled   bool
	handleErr error
}

func (h errSlogHandler) Enabled(context.Context, slog.Level) bool  { return h.enabled }
func (h errSlogHandler) Handle(context.Context, slog.Record) error { return h.handleErr }
func (h errSlogHandler) WithAttrs([]slog.Attr) slog.Handler        { return h }
func (h errSlogHandler) WithGroup(string) slog.Handler             { return h }
