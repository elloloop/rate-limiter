package observability

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"log/slog"
	"net/url"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func decodeJSONLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("invalid json %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

func remoteTraceHeader(t *testing.T) (string, trace.TraceID) {
	t.Helper()
	tid := trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	sid := trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(trace.ContextWithSpanContext(context.Background(), sc), carrier)
	return carrier["traceparent"], tid
}

func TestOutcomeContextAndSanitize(t *testing.T) {
	SetRefusal(context.Background(), "ignored")
	SetFault(context.Background(), "ignored")
	SetVerifiedCaller(context.Background(), "ignored")

	if got := SanitizeLogValue("a\nb\rc\x7f"); got != "a_b_c_" {
		t.Fatalf("SanitizeLogValue = %q", got)
	}

	o := &RequestOutcome{}
	ctx := WithRequestOutcome(context.Background(), o)
	SetRefusal(ctx, "rate_limited")
	SetFault(ctx, "boom\nline")
	SetVerifiedCaller(ctx, "svc", "id-1")

	refusal, fault, svc, ids := o.snapshot()
	if refusal != "rate_limited" || fault != "boom_line" || svc != "svc" || len(ids) != 1 || ids[0] != "id-1" {
		t.Fatalf("snapshot = (%q, %q, %q, %+v)", refusal, fault, svc, ids)
	}
}

func TestUnaryServerInterceptorTrustedUntrustedRefusalAndFault(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	var buf syncBuf
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	tpHeader, upstreamTID := remoteTraceHeader(t)

	icTrusted := UnaryServerInterceptor(UnaryConfig{
		Logger:         logger,
		TracerProvider: tp,
		TrustedCallers: []string{"spiffe://example.test/gateway"},
		ResolvePeer:    func(context.Context) (string, []string) { return "gateway", []string{"spiffe://example.test/gateway"} },
	})
	ctx1 := metadata.NewIncomingContext(context.Background(), metadata.Pairs("traceparent", tpHeader, "x-request-id", "req-trusted"))
	_, err := icTrusted(ctx1, nil, &grpc.UnaryServerInfo{FullMethod: "/quota.v1.QuotaService/Consume"}, func(ctx context.Context, _ any) (any, error) {
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("trusted call: %v", err)
	}

	icTrustedBySvc := UnaryServerInterceptor(UnaryConfig{
		Logger:         logger,
		TracerProvider: tp,
		TrustedCallers: []string{"gateway"},
		ResolvePeer:    func(context.Context) (string, []string) { return "gateway", nil },
	})
	_, _ = icTrustedBySvc(ctx1, nil, &grpc.UnaryServerInfo{FullMethod: "/quota.v1.QuotaService/Reserve"}, func(ctx context.Context, _ any) (any, error) {
		return "ok", nil
	})

	icUntrusted := UnaryServerInterceptor(UnaryConfig{
		Logger:         logger,
		TracerProvider: tp,
		TrustedCallers: []string{"other-svc"},
		ResolvePeer:    func(context.Context) (string, []string) { return "external", nil },
	})
	ctx2 := metadata.NewIncomingContext(context.Background(), metadata.Pairs("traceparent", tpHeader, "x-request-id", "bad header!\n"))
	_, err = icUntrusted(ctx2, nil, &grpc.UnaryServerInfo{FullMethod: "/quota.v1.QuotaService/Consume"}, func(ctx context.Context, _ any) (any, error) {
		SetRefusal(ctx, "rate_limited")
		return "denied", nil
	})
	if err != nil {
		t.Fatalf("policy refusal call: %v", err)
	}

	ctx3 := context.Background()
	_, _ = icUntrusted(ctx3, nil, &grpc.UnaryServerInfo{FullMethod: "/quota.v1.QuotaService/GetReservation"}, func(context.Context, any) (any, error) {
		return nil, status.Error(codes.NotFound, "missing")
	})
	_, _ = icUntrusted(ctx3, nil, &grpc.UnaryServerInfo{FullMethod: "/quota.v1.QuotaService/Consume"}, func(context.Context, any) (any, error) {
		return nil, errors.New("backend redis failure")
	})

	icDefaults := UnaryServerInterceptor(UnaryConfig{TrustAllCallers: true})
	_, _ = icDefaults(ctx1, nil, &grpc.UnaryServerInfo{FullMethod: "/quota.v1.QuotaService/GetRedisStatus"}, func(context.Context, any) (any, error) {
		return nil, nil
	})

	spans := sr.Ended()
	var joined, linked bool
	for _, sp := range spans {
		if sp.SpanContext().TraceID() == upstreamTID && sp.Parent().IsValid() {
			joined = true
		}
		if sp.SpanContext().TraceID() != upstreamTID && len(sp.Links()) == 1 && sp.Links()[0].SpanContext.TraceID() == upstreamTID {
			linked = true
		}
	}
	if !joined || !linked {
		t.Fatalf("joined=%v linked=%v", joined, linked)
	}

	recs := decodeJSONLines(t, buf.String())
	var sawRefusal, sawErr, sawReqWithCallerTrace bool
	for _, rec := range recs {
		switch rec["msg"] {
		case "refusal":
			if rec["reason_code"] == "rate_limited" {
				sawRefusal = true
			}
		case "request_error":
			if rec["cause"] != "" {
				sawErr = true
			}
		case "request":
			if rec["caller_trace_id"] == upstreamTID.String() {
				sawReqWithCallerTrace = true
			}
		}
	}
	if !sawRefusal || !sawErr || !sawReqWithCallerTrace {
		t.Fatalf("logs incomplete: refusal=%v err=%v callerTrace=%v\n%s", sawRefusal, sawErr, sawReqWithCallerTrace, buf.String())
	}
}

func TestExtractVerifiedPeerAndHelpers(t *testing.T) {
	svc, ids := ExtractVerifiedPeer(context.Background())
	if svc != "" || ids != nil {
		t.Fatalf("empty peer = (%q, %+v)", svc, ids)
	}
	unverifiedCtx := peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{}})
	if svc, ids = ExtractVerifiedPeer(unverifiedCtx); svc != "" || ids != nil {
		t.Fatalf("unverified peer = (%q, %+v)", svc, ids)
	}

	u, _ := url.Parse("spiffe://example.test/gateway")
	cert := &x509.Certificate{
		URIs:     []*url.URL{u},
		DNSNames: []string{"gw.example.test"},
		Subject:  pkix.Name{CommonName: "gateway-cn"},
	}
	pCtx := peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}}},
	})
	svc, ids = ExtractVerifiedPeer(pCtx)
	if svc != "spiffe://example.test/gateway" || len(ids) != 3 {
		t.Fatalf("cert peer = (%q, %+v)", svc, ids)
	}

	dnsOnly := &x509.Certificate{DNSNames: []string{"svc.example.test"}, Subject: pkix.Name{CommonName: "cn"}}
	if s, _ := identitiesFromCert(dnsOnly); s != "svc.example.test" {
		t.Fatalf("dnsOnly primary = %q", s)
	}
	cnOnly := &x509.Certificate{Subject: pkix.Name{CommonName: "cn-only"}}
	if s, _ := identitiesFromCert(cnOnly); s != "cn-only" {
		t.Fatalf("cnOnly primary = %q", s)
	}

	for _, c := range []codes.Code{
		codes.InvalidArgument, codes.NotFound, codes.AlreadyExists,
		codes.PermissionDenied, codes.Unauthenticated, codes.FailedPrecondition,
		codes.ResourceExhausted, codes.Aborted,
	} {
		if RefusalReasonForCode(c) == "" {
			t.Fatalf("empty reason for %v", c)
		}
	}

	if TrustedCallerSet([]string{" , "}) == nil {
		t.Fatal("expected empty map when slice has only whitespace")
	}
	if isTrustedCaller(nil, "a", nil) {
		t.Fatal("expected false for nil trusted map")
	}
	if isTrustedCaller(map[string]bool{"other": true}, "a", []string{"b"}) {
		t.Fatal("expected false when neither svc nor id matches")
	}
	if isValidToken("", 10) || isValidToken("toolongstring", 5) {
		t.Fatal("expected invalid tokens")
	}

	carrier := metadataCarrier{md: metadata.MD{}}
	carrier.Set("k", "v")
	if carrier.Get("k") != "v" || carrier.Get("missing") != "" || len(carrier.Keys()) != 1 {
		t.Fatalf("metadataCarrier mismatch: %+v", carrier.md)
	}
}
