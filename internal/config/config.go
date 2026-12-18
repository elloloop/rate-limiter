package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Product              string
	Environment          string
	GRPCBindAddr         string
	RedisURL             string
	RedisMode            string
	EventSink            string
	EventDatabaseURL     string
	MetricsBindAddr      string
	TLSEnabled           bool
	TLSCertFile          string
	TLSKeyFile           string
	MTLSEnabled          bool
	MTLSClientCAFile     string
	LogLevel             string
	TraceTrustedCallers  []string
	TraceTrustAllCallers bool

	traceTrustAllErr error
}

func Load() Config {
	cfg := Config{
		Product:             env("QUOTA_PRODUCT", "default"),
		Environment:         env("QUOTA_ENVIRONMENT", "local"),
		GRPCBindAddr:        env("QUOTA_GRPC_BIND_ADDR", "0.0.0.0:8080"),
		RedisURL:            env("QUOTA_REDIS_URL", "redis://localhost:6379/0"),
		RedisMode:           env("QUOTA_REDIS_MODE", "single_primary"),
		EventSink:           env("QUOTA_EVENT_SINK", "none"),
		EventDatabaseURL:    env("QUOTA_EVENT_DATABASE_URL", ""),
		MetricsBindAddr:     env("QUOTA_METRICS_BIND_ADDR", "0.0.0.0:9090"),
		TLSEnabled:          envBool("QUOTA_TLS_ENABLED", false),
		TLSCertFile:         env("QUOTA_TLS_CERT_FILE", "/etc/quota/tls/server.crt"),
		TLSKeyFile:          env("QUOTA_TLS_KEY_FILE", "/etc/quota/tls/server.key"),
		MTLSEnabled:         envBool("QUOTA_MTLS_ENABLED", false),
		MTLSClientCAFile:    env("QUOTA_MTLS_CLIENT_CA_FILE", "/etc/quota/tls/client-ca.crt"),
		LogLevel:            strings.ToLower(env("QUOTA_LOG_LEVEL", "info")),
		TraceTrustedCallers: parseCSV(os.Getenv("QUOTA_TRACE_TRUSTED_CALLERS")),
	}
	if raw := strings.TrimSpace(os.Getenv("QUOTA_TRACE_TRUST_ALL_CALLERS")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			cfg.traceTrustAllErr = fmt.Errorf("QUOTA_TRACE_TRUST_ALL_CALLERS=%q is unsupported; use a boolean", raw)
		} else {
			cfg.TraceTrustAllCallers = v
		}
	}
	return cfg
}

func (c Config) Validate() error {
	if c.RedisMode != "single_primary" {
		return fmt.Errorf("QUOTA_REDIS_MODE=%q is unsupported in v1; use single_primary", c.RedisMode)
	}
	switch c.EventSink {
	case "none", "stdout", "postgres":
	default:
		return errors.New("QUOTA_EVENT_SINK must be one of none, stdout, postgres")
	}
	if c.EventSink == "postgres" && c.EventDatabaseURL == "" {
		return errors.New("QUOTA_EVENT_DATABASE_URL is required when QUOTA_EVENT_SINK=postgres")
	}
	if c.TLSEnabled && (c.TLSCertFile == "" || c.TLSKeyFile == "") {
		return errors.New("TLS cert and key files are required when QUOTA_TLS_ENABLED=true")
	}
	if c.MTLSEnabled && !c.TLSEnabled {
		return errors.New("QUOTA_TLS_ENABLED=true is required when QUOTA_MTLS_ENABLED=true")
	}
	if c.MTLSEnabled && c.MTLSClientCAFile == "" {
		return errors.New("QUOTA_MTLS_CLIENT_CA_FILE is required when QUOTA_MTLS_ENABLED=true")
	}
	if c.traceTrustAllErr != nil {
		return c.traceTrustAllErr
	}
	return nil
}

func parseCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func (c Config) Redacted() Config {
	c.RedisURL = redactURL(c.RedisURL)
	c.EventDatabaseURL = redactURL(c.EventDatabaseURL)
	return c
}

func redactURL(raw string) string {
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "[redacted]"
	}
	if parsed.User != nil {
		username := parsed.User.Username()
		if _, hasPassword := parsed.User.Password(); hasPassword {
			parsed.User = url.UserPassword(username, "xxxxx")
		}
	}
	query := parsed.Query()
	for key := range query {
		if redactedQueryKey(key) {
			query.Set(key, "xxxxx")
		}
	}
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func redactedQueryKey(key string) bool {
	switch strings.ToLower(key) {
	case "password", "pass", "token", "apikey", "api_key":
		return true
	default:
		return false
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return parsed
}
