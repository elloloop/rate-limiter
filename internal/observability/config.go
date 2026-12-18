// Package observability configures OpenTelemetry traces, metrics, and logs
// from standard OTEL_* environment variables. Network export is opt-in and
// disabled by default unless an OTLP endpoint is configured.
package observability

import (
	"fmt"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	// DefaultServiceName is used for service.name unless OTEL_SERVICE_NAME is set.
	DefaultServiceName = "rate-limiter"

	ProtocolHTTPProtobuf = "http/protobuf"
	ProtocolGRPC         = "grpc"
)

// SignalConfig captures resolved OTLP export settings for one telemetry signal.
type SignalConfig struct {
	Enabled  bool
	Endpoint string
	Protocol string
	FromBase bool
}

// Config holds the resolved OpenTelemetry settings parsed from OTEL_* env vars.
type Config struct {
	ServiceName string
	SDKDisabled bool
	Traces      SignalConfig
	Metrics     SignalConfig
	Logs        SignalConfig
	Sampler     string
	SamplerArg  float64
	HasArg      bool
}

// AnyEnabled reports whether any OTLP signal exporter is enabled.
func (c Config) AnyEnabled() bool {
	return !c.SDKDisabled && (c.Traces.Enabled || c.Metrics.Enabled || c.Logs.Enabled)
}

// LoadFromEnv reads and validates standard OTEL_* environment variables.
func LoadFromEnv() (Config, error) {
	cfg := Config{
		ServiceName: strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME")),
		Sampler:     "parentbased_always_on",
		SamplerArg:  1.0,
	}
	if cfg.ServiceName == "" {
		cfg.ServiceName = DefaultServiceName
	}

	disabled, _, err := parseOptionalBoolEnv("OTEL_SDK_DISABLED")
	if err != nil {
		return Config{}, err
	}
	cfg.SDKDisabled = disabled

	baseEndpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	if baseEndpoint != "" {
		if err := ValidateEndpoint("OTEL_EXPORTER_OTLP_ENDPOINT", baseEndpoint); err != nil {
			return Config{}, err
		}
	}

	baseProtocol := strings.ToLower(strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL")))
	if baseProtocol == "" {
		baseProtocol = ProtocolHTTPProtobuf
	}
	if err := validateProtocol("OTEL_EXPORTER_OTLP_PROTOCOL", baseProtocol); err != nil {
		return Config{}, err
	}

	if cfg.Traces, err = resolveSignal("TRACES", baseEndpoint, baseProtocol); err != nil {
		return Config{}, err
	}
	if cfg.Metrics, err = resolveSignal("METRICS", baseEndpoint, baseProtocol); err != nil {
		return Config{}, err
	}
	if cfg.Logs, err = resolveSignal("LOGS", baseEndpoint, baseProtocol); err != nil {
		return Config{}, err
	}

	if sampler := strings.ToLower(strings.TrimSpace(os.Getenv("OTEL_TRACES_SAMPLER"))); sampler != "" {
		cfg.Sampler = sampler
	}
	if argRaw := strings.TrimSpace(os.Getenv("OTEL_TRACES_SAMPLER_ARG")); argRaw != "" {
		v, err := strconv.ParseFloat(argRaw, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
			return Config{}, fmt.Errorf("OTEL_TRACES_SAMPLER_ARG=%q must be a float in [0, 1]", argRaw)
		}
		cfg.SamplerArg = v
		cfg.HasArg = true
	}
	if _, err := cfg.BuildSampler(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// BuildSampler constructs the configured OpenTelemetry sdktrace.Sampler.
func (c Config) BuildSampler() (sdktrace.Sampler, error) {
	ratio := c.SamplerArg
	if !c.HasArg && ratio == 0 {
		ratio = 1.0
	}
	switch strings.ToLower(c.Sampler) {
	case "", "parentbased_always_on":
		return sdktrace.ParentBased(sdktrace.AlwaysSample()), nil
	case "parentbased_always_off":
		return sdktrace.ParentBased(sdktrace.NeverSample()), nil
	case "parentbased_traceidratio":
		return sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio)), nil
	case "always_on":
		return sdktrace.AlwaysSample(), nil
	case "always_off":
		return sdktrace.NeverSample(), nil
	case "traceidratio":
		return sdktrace.TraceIDRatioBased(ratio), nil
	default:
		return nil, fmt.Errorf("OTEL_TRACES_SAMPLER=%q is unsupported", c.Sampler)
	}
}

// ValidateEndpoint verifies raw is an http:// or https:// URL with a non-empty host.
func ValidateEndpoint(envName, raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s invalid URL %q: %w", envName, raw, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("%s=%q must use http:// or https:// scheme", envName, raw)
	}
	if u.Host == "" {
		return fmt.Errorf("%s=%q must include a host", envName, raw)
	}
	return nil
}

func resolveSignal(signal, baseEndpoint, baseProtocol string) (SignalConfig, error) {
	expEnv := "OTEL_" + signal + "_EXPORTER"
	exp := strings.ToLower(strings.TrimSpace(os.Getenv(expEnv)))
	switch exp {
	case "", "otlp", "none":
	default:
		return SignalConfig{}, fmt.Errorf("%s=%q is unsupported; use otlp or none", expEnv, exp)
	}

	epEnv := "OTEL_EXPORTER_OTLP_" + signal + "_ENDPOINT"
	endpoint := strings.TrimSpace(os.Getenv(epEnv))
	fromBase := false
	if endpoint != "" {
		if err := ValidateEndpoint(epEnv, endpoint); err != nil {
			return SignalConfig{}, err
		}
	} else if baseEndpoint != "" {
		endpoint = baseEndpoint
		fromBase = true
	}

	protoEnv := "OTEL_EXPORTER_OTLP_" + signal + "_PROTOCOL"
	protocol := strings.ToLower(strings.TrimSpace(os.Getenv(protoEnv)))
	if protocol == "" {
		protocol = baseProtocol
	}
	if err := validateProtocol(protoEnv, protocol); err != nil {
		return SignalConfig{}, err
	}

	return SignalConfig{
		Enabled:  exp != "none" && endpoint != "" && expEnv != "",
		Endpoint: endpoint,
		Protocol: protocol,
		FromBase: fromBase,
	}, nil
}

func parseOptionalBoolEnv(envName string) (bool, bool, error) {
	raw := strings.TrimSpace(os.Getenv(envName))
	if raw == "" {
		return false, false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, true, fmt.Errorf("%s=%q is unsupported; use a boolean", envName, raw)
	}
	return v, true, nil
}

func validateProtocol(envName, protocol string) error {
	switch protocol {
	case ProtocolHTTPProtobuf, ProtocolGRPC:
		return nil
	default:
		return fmt.Errorf("%s=%q is unsupported; use http/protobuf or grpc", envName, protocol)
	}
}
