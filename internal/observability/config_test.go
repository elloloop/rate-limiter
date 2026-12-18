package observability

import (
	"testing"
)

func TestLoadFromEnvDefaultsOff(t *testing.T) {
	for _, k := range []string{
		"OTEL_SERVICE_NAME",
		"OTEL_SDK_DISABLED",
		"OTEL_EXPORTER_OTLP_ENDPOINT",
		"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
		"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
		"OTEL_EXPORTER_OTLP_PROTOCOL",
		"OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
		"OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
		"OTEL_EXPORTER_OTLP_LOGS_PROTOCOL",
		"OTEL_TRACES_EXPORTER",
		"OTEL_METRICS_EXPORTER",
		"OTEL_LOGS_EXPORTER",
		"OTEL_TRACES_SAMPLER",
		"OTEL_TRACES_SAMPLER_ARG",
	} {
		t.Setenv(k, "")
	}

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv: %v", err)
	}
	if cfg.ServiceName != DefaultServiceName {
		t.Fatalf("ServiceName = %q, want %q", cfg.ServiceName, DefaultServiceName)
	}
	if cfg.AnyEnabled() {
		t.Fatal("AnyEnabled = true, want false by default")
	}
}

func TestLoadFromEnvValidatesEndpointsAndOptions(t *testing.T) {
	t.Run("shared http and per-signal overrides", func(t *testing.T) {
		t.Setenv("OTEL_SERVICE_NAME", "custom-quota")
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector.example.test:4318")
		t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "https://metrics.example.test:4317/v1/metrics")
		t.Setenv("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "grpc")
		t.Setenv("OTEL_LOGS_EXPORTER", "none")
		t.Setenv("OTEL_TRACES_SAMPLER", "parentbased_traceidratio")
		t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.25")

		cfg, err := LoadFromEnv()
		if err != nil {
			t.Fatalf("LoadFromEnv: %v", err)
		}
		if !cfg.AnyEnabled() || !cfg.Traces.Enabled || !cfg.Metrics.Enabled || cfg.Logs.Enabled {
			t.Fatalf("unexpected enabled state: %+v", cfg)
		}
		if cfg.Traces.Protocol != ProtocolHTTPProtobuf || cfg.Metrics.Protocol != ProtocolGRPC {
			t.Fatalf("unexpected protocols: %+v", cfg)
		}
		if cfg.ServiceName != "custom-quota" || cfg.SamplerArg != 0.25 {
			t.Fatalf("unexpected service/sampler: %+v", cfg)
		}
	})

	t.Run("sdk disabled suppresses export", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector.example.test:4318")
		t.Setenv("OTEL_SDK_DISABLED", "true")
		cfg, err := LoadFromEnv()
		if err != nil {
			t.Fatalf("LoadFromEnv: %v", err)
		}
		if cfg.AnyEnabled() {
			t.Fatal("AnyEnabled = true when OTEL_SDK_DISABLED=true")
		}
	})

	cases := []struct {
		name string
		env  map[string]string
	}{
		{"invalid base scheme", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "ftp://collector.example.test:4318"}},
		{"missing host", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "https:///v1/traces"}},
		{"malformed url", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://[::1"}},
		{"invalid trace endpoint", map[string]string{"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "grpc://collector.example.test:4317"}},
		{"invalid metrics endpoint", map[string]string{"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": "localhost:4318"}},
		{"invalid logs endpoint", map[string]string{"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "ftp://collector.example.test"}},
		{"invalid sdk disabled", map[string]string{"OTEL_SDK_DISABLED": "notabool"}},
		{"invalid base protocol", map[string]string{"OTEL_EXPORTER_OTLP_PROTOCOL": "thrift"}},
		{"invalid signal protocol", map[string]string{"OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "ws"}},
		{"invalid exporter", map[string]string{"OTEL_TRACES_EXPORTER": "zipkin"}},
		{"invalid sampler", map[string]string{"OTEL_TRACES_SAMPLER": "probabilistic"}},
		{"invalid sampler arg", map[string]string{"OTEL_TRACES_SAMPLER_ARG": "1.5"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if _, err := LoadFromEnv(); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestBuildSamplerVariants(t *testing.T) {
	for _, name := range []string{
		"",
		"parentbased_always_on",
		"parentbased_always_off",
		"parentbased_traceidratio",
		"always_on",
		"always_off",
		"traceidratio",
	} {
		s, err := (Config{Sampler: name}).BuildSampler()
		if err != nil || s == nil {
			t.Fatalf("BuildSampler(%q) = (%v, %v)", name, s, err)
		}
	}
}
