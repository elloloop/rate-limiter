package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
	collogpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	quotav1 "github.com/elloloop/rate-limiter/gen/quota/v1"
	"github.com/elloloop/rate-limiter/internal/config"
	"github.com/elloloop/rate-limiter/internal/observability"
	"github.com/elloloop/rate-limiter/ratelimiterserver"
	"github.com/elloloop/rate-limiter/ratelimiterserver/backend"
)

type fakeOTLPCollector struct {
	mu      sync.Mutex
	traces  []*coltracepb.ExportTraceServiceRequest
	metrics []*colmetricpb.ExportMetricsServiceRequest
	logs    []*collogpb.ExportLogsServiceRequest
	raw     []string
}

func (c *fakeOTLPCollector) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/traces", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req coltracepb.ExportTraceServiceRequest
		_ = proto.Unmarshal(body, &req)
		c.mu.Lock()
		c.traces = append(c.traces, &req)
		c.raw = append(c.raw, string(body))
		c.mu.Unlock()
		resp, _ := proto.Marshal(&coltracepb.ExportTraceServiceResponse{})
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(resp)
	})
	mux.HandleFunc("/v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req colmetricpb.ExportMetricsServiceRequest
		_ = proto.Unmarshal(body, &req)
		c.mu.Lock()
		c.metrics = append(c.metrics, &req)
		c.raw = append(c.raw, string(body))
		c.mu.Unlock()
		resp, _ := proto.Marshal(&colmetricpb.ExportMetricsServiceResponse{})
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(resp)
	})
	mux.HandleFunc("/v1/logs", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req collogpb.ExportLogsServiceRequest
		_ = proto.Unmarshal(body, &req)
		c.mu.Lock()
		c.logs = append(c.logs, &req)
		c.raw = append(c.raw, string(body))
		c.mu.Unlock()
		resp, _ := proto.Marshal(&collogpb.ExportLogsServiceResponse{})
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(resp)
	})
	return mux
}

func (c *fakeOTLPCollector) spans() []*tracepb.Span {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*tracepb.Span
	for _, req := range c.traces {
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				out = append(out, ss.GetSpans()...)
			}
		}
	}
	return out
}

func (c *fakeOTLPCollector) metricNames() map[string]bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]bool{}
	for _, req := range c.metrics {
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					out[m.GetName()] = true
				}
			}
		}
	}
	return out
}

func (c *fakeOTLPCollector) logBodies() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, req := range c.logs {
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				for _, lr := range sl.GetLogRecords() {
					out = append(out, lr.GetBody().GetStringValue())
				}
			}
		}
	}
	return out
}

type fakeE2EBackend struct {
	backend.Backend
	mu  sync.Mutex
	res backend.DecisionResult
	err error
}

func (b *fakeE2EBackend) setNext(res backend.DecisionResult, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.res = res
	b.err = err
}

func (b *fakeE2EBackend) Consume(_ context.Context, _ string, _ time.Time, ops []backend.LimitOp, _ bool, decisionID string) (backend.DecisionResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return backend.DecisionResult{}, b.err
	}
	res := b.res
	res.DecisionID = decisionID
	res.Statuses = make([]backend.ScriptStatus, len(ops))
	for i, op := range ops {
		res.Statuses[i] = backend.ScriptStatus{
			LimitID:   op.LimitID,
			Used:      1,
			Remaining: 9,
			Allowed:   res.Allowed,
		}
	}
	return res, nil
}

func TestE2E_FakeOTLPCollector_SucceedRefusedFail(t *testing.T) {
	collector := &fakeOTLPCollector{}
	collectorSrv := httptest.NewServer(collector.handler())
	defer collectorSrv.Close()

	t.Setenv("OTEL_SERVICE_NAME", "rate-limiter")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collectorSrv.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")

	var stdoutBuf bytes.Buffer
	tel, err := observability.Setup(context.Background(), observability.SetupOptions{
		Level:        slog.LevelInfo,
		Version:      "0.5.3",
		StdoutWriter: &stdoutBuf,
	})
	if err != nil {
		t.Fatalf("observability.Setup: %v", err)
	}
	if !tel.Enabled {
		t.Fatal("expected tel.Enabled = true")
	}

	be := &fakeE2EBackend{}
	svc, err := ratelimiterserver.New(ratelimiterserver.Options{
		Product:        "acme",
		Environment:    "test",
		Backend:        be,
		Logger:         tel.Logger,
		TracerProvider: tel.TracerProvider,
		MeterProvider:  tel.MeterProvider,
	})
	if err != nil {
		t.Fatalf("ratelimiterserver.New: %v", err)
	}

	cfg := config.Config{
		TraceTrustedCallers:  []string{"spiffe://example.test/trusted-caller"},
		TraceTrustAllCallers: false,
	}
	grpcSrv := grpc.NewServer(grpc.UnaryInterceptor(observability.UnaryServerInterceptor(observability.UnaryConfig{
		Logger:          tel.Logger,
		TracerProvider:  tel.TracerProvider,
		TrustedCallers:  cfg.TraceTrustedCallers,
		TrustAllCallers: cfg.TraceTrustAllCallers,
		ResolvePeer: func(ctx context.Context) (string, []string) {
			md, _ := metadata.FromIncomingContext(ctx)
			if vals := md.Get("x-test-caller"); len(vals) > 0 {
				return vals[0], vals
			}
			return "anonymous", nil
		},
	})))
	quotav1.RegisterQuotaServiceServer(grpcSrv, svc)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = grpcSrv.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := quotav1.NewQuotaServiceClient(conn)

	validLimit := []*quotav1.Limit{{
		LimitId:   "req_limit",
		ScopeKey:  "org:acme",
		Action:    "api.request",
		Unit:      "requests",
		Algorithm: quotav1.Algorithm_ALGORITHM_FIXED_WINDOW_DURATION,
		Window: &quotav1.Window{
			Type:       quotav1.WindowType_WINDOW_TYPE_DURATION,
			DurationMs: 60000,
		},
		Limit: 10,
	}}

	// 1. SUCCEED: allowed quota consume from untrusted caller -> new root trace linked to caller's trace.
	be.setNext(backend.DecisionResult{Allowed: true}, nil)
	untrustedCallerTraceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	untrustedCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"traceparent", "00-"+untrustedCallerTraceID+"-00f067aa0ba902b7-01",
		"x-request-id", "req-succeed-1",
		"x-test-caller", "untrusted-edge",
		"authorization", "Bearer super-secret-token",
	))
	okResp, err := client.Consume(untrustedCtx, &quotav1.ConsumeRequest{
		RequestId: "consume-ok-1",
		Action:    "api.request",
		Cost:      1,
		Limits:    validLimit,
		Context: &quotav1.RequestContext{
			Metadata: map[string]string{"email": "user@example.com"},
		},
	})
	if err != nil || !okResp.GetDecision().GetAllowed() {
		t.Fatalf("Consume allowed = (%v, %v)", okResp, err)
	}

	// Verify trusted caller joins the incoming trace directly.
	trustedCallerTraceID := "aaaaaaaaaaaa44448888bbbbbbbbbbbb"
	trustedCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"traceparent", "00-"+trustedCallerTraceID+"-1111222233334444-01",
		"x-request-id", "req-trusted-1",
		"x-test-caller", "spiffe://example.test/trusted-caller",
	))
	if _, err := client.Consume(trustedCtx, &quotav1.ConsumeRequest{
		RequestId: "consume-trusted-1",
		Action:    "api.request",
		Cost:      1,
		Limits:    validLimit,
	}); err != nil {
		t.Fatalf("Consume trusted: %v", err)
	}

	// 2. REFUSED: quota exceeded decision emits refusal log and quota_denials_total metric.
	be.setNext(backend.DecisionResult{Allowed: false}, nil)
	refusedCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"x-request-id", "req-refused-1",
		"x-test-caller", "gateway-service",
	))
	deniedResp, err := client.Consume(refusedCtx, &quotav1.ConsumeRequest{
		RequestId: "consume-denied-1",
		Action:    "api.request",
		Cost:      1,
		Limits:    validLimit,
	})
	if err != nil || deniedResp.GetDecision().GetAllowed() {
		t.Fatalf("Consume denied = (%v, %v)", deniedResp, err)
	}

	// 3. FAIL: Redis error triggers Unavailable RPC error, request_error log, and Error OTLP spans.
	be.setNext(backend.DecisionResult{}, errors.New("redis connection reset"))
	failCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"x-request-id", "req-fail-1",
		"x-test-caller", "gateway-service",
	))
	_, err = client.Consume(failCtx, &quotav1.ConsumeRequest{
		RequestId: "consume-fail-1",
		Action:    "api.request",
		Cost:      1,
		Limits:    validLimit,
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Consume fault code = %v, want Unavailable", status.Code(err))
	}

	// Scrape Prometheus /metrics before shutdown flush.
	metricsReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsRec := httptest.NewRecorder()
	svc.Metrics().Handler().ServeHTTP(metricsRec, metricsReq)
	if metricsRec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", metricsRec.Code)
	}
	metricsBody := metricsRec.Body.String()

	grpcSrv.GracefulStop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tel.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("tel.Shutdown: %v", err)
	}

	type logEntry struct {
		Msg               string   `json:"msg"`
		Method            string   `json:"method"`
		ResultCode        string   `json:"result_code"`
		DurationMS        *int64   `json:"duration_ms"`
		TraceID           string   `json:"trace_id"`
		CallerTraceID     string   `json:"caller_trace_id"`
		RequestID         string   `json:"request_id"`
		CallingService    string   `json:"calling_service"`
		VerifiedCallerIDs []string `json:"verified_caller_ids"`
		ReasonCode        string   `json:"reason_code"`
		Cause             string   `json:"cause"`
	}
	var entries []logEntry
	for _, line := range strings.Split(strings.TrimSpace(stdoutBuf.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var e logEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("invalid JSON line %q: %v", line, err)
		}
		entries = append(entries, e)
	}

	var sawSucceed, sawRefusal, sawFailErr, sawFailReq bool
	for _, e := range entries {
		if e.Msg == "request" && e.RequestID == "req-succeed-1" && e.ResultCode == "ok" && e.Method == "/quota.v1.QuotaService/Consume" {
			if e.DurationMS == nil || e.TraceID == "" || e.CallerTraceID != untrustedCallerTraceID || e.CallingService != "untrusted-edge" || !slices.Contains(e.VerifiedCallerIDs, "untrusted-edge") {
				t.Fatalf("unexpected succeed log fields: %+v", e)
			}
			sawSucceed = true
		}
		if e.Msg == "refusal" && e.RequestID == "req-refused-1" && e.ReasonCode == "limit_exceeded" {
			sawRefusal = true
		}
		if e.Msg == "request_error" && e.RequestID == "req-fail-1" && strings.Contains(e.Cause, "redis connection reset") {
			sawFailErr = true
		}
		if e.Msg == "request" && e.RequestID == "req-fail-1" && e.ResultCode == "unavailable" {
			sawFailReq = true
		}
	}
	if !sawSucceed || !sawRefusal || !sawFailErr || !sawFailReq {
		t.Fatalf("missing expected stdout JSON log lines (succeed=%v refusal=%v failErr=%v failReq=%v)\n%s",
			sawSucceed, sawRefusal, sawFailErr, sawFailReq, stdoutBuf.String())
	}

	otlpLogs := collector.logBodies()
	for _, want := range []string{"request", "refusal", "request_error"} {
		if !slices.Contains(otlpLogs, want) {
			t.Fatalf("missing OTLP log body %q (saw %+v)", want, otlpLogs)
		}
	}

	var sawServerSpan, sawRedisSpan, sawLinkedUntrusted, sawJoinedTrusted, sawFaultSpan bool
	for _, sp := range collector.spans() {
		traceIDHex := trace.TraceID(sp.GetTraceId()).String()
		switch sp.GetName() {
		case "/quota.v1.QuotaService/Consume":
			sawServerSpan = true
			if sp.GetKind() == tracepb.Span_SPAN_KIND_SERVER && len(sp.GetLinks()) == 1 {
				if linkTID := trace.TraceID(sp.GetLinks()[0].GetTraceId()).String(); linkTID == untrustedCallerTraceID && traceIDHex != untrustedCallerTraceID {
					sawLinkedUntrusted = true
				}
			}
			if traceIDHex == trustedCallerTraceID {
				sawJoinedTrusted = true
			}
			if sp.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR {
				sawFaultSpan = true
			}
		case "redis.Consume":
			if sp.GetKind() == tracepb.Span_SPAN_KIND_CLIENT {
				sawRedisSpan = true
			}
		}
	}
	if !sawServerSpan || !sawRedisSpan || !sawLinkedUntrusted || !sawJoinedTrusted || !sawFaultSpan {
		t.Fatalf("missing expected OTLP spans (server=%v redis=%v linked=%v joined=%v fault=%v)",
			sawServerSpan, sawRedisSpan, sawLinkedUntrusted, sawJoinedTrusted, sawFaultSpan)
	}

	otlpMetrics := collector.metricNames()
	for _, metricName := range []string{
		"quota_requests_total",
		"quota_request_duration_ms",
		"quota_denials_total",
		"quota_redis_errors_total",
	} {
		if !strings.Contains(metricsBody, metricName) {
			t.Fatalf("Prometheus /metrics missing %q", metricName)
		}
		if !otlpMetrics[metricName] {
			t.Fatalf("OTLP exported metrics missing %q (saw %+v)", metricName, otlpMetrics)
		}
	}

	collector.mu.Lock()
	rawAll := strings.Join(collector.raw, "\n")
	collector.mu.Unlock()
	combined := fmt.Sprintf("%s\n%s\n%s", stdoutBuf.String(), metricsBody, rawAll)
	for _, piiOrSecret := range []string{
		"super-secret-token",
		"user@example.com",
		"127.0.0.1",
	} {
		if strings.Contains(combined, piiOrSecret) {
			t.Fatalf("telemetry leaked sensitive/PII string %q", piiOrSecret)
		}
	}
}
