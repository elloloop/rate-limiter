package observability

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const (
	requestIDHeader = "x-request-id"
	maxRequestIDLen = 128
)

type outcomeContextKey struct{}

// RequestOutcome records per-RPC refusal reason codes, internal fault causes,
// and verified caller identities during request execution.
type RequestOutcome struct {
	mu                sync.Mutex
	refusalReason     string
	faultCause        string
	callingService    string
	verifiedCallerIDs []string
}

// WithRequestOutcome returns a child context carrying outcome.
func WithRequestOutcome(ctx context.Context, outcome *RequestOutcome) context.Context {
	return context.WithValue(ctx, outcomeContextKey{}, outcome)
}

// SetRefusal records a fixed low-cardinality refusal reason code if present.
func SetRefusal(ctx context.Context, reasonCode string) {
	o, ok := ctx.Value(outcomeContextKey{}).(*RequestOutcome)
	if !ok || o == nil || reasonCode == "" {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.refusalReason == "" {
		o.refusalReason = SanitizeLogValue(reasonCode)
	}
}

// SetFault records an internal fault cause on the active RequestOutcome.
func SetFault(ctx context.Context, cause string) {
	o, ok := ctx.Value(outcomeContextKey{}).(*RequestOutcome)
	if !ok || o == nil || cause == "" {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.faultCause == "" {
		o.faultCause = SanitizeLogValue(cause)
	}
}

// SetVerifiedCaller stores the authenticated calling service and verified IDs.
func SetVerifiedCaller(ctx context.Context, callingService string, ids ...string) {
	o, ok := ctx.Value(outcomeContextKey{}).(*RequestOutcome)
	if !ok || o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if callingService != "" {
		o.callingService = SanitizeLogValue(callingService)
	}
	for _, id := range ids {
		if id != "" {
			o.verifiedCallerIDs = append(o.verifiedCallerIDs, SanitizeLogValue(id))
		}
	}
}

func (o *RequestOutcome) snapshot() (refusal, fault, callingService string, callerIDs []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	callerIDs = append([]string(nil), o.verifiedCallerIDs...)
	return o.refusalReason, o.faultCause, o.callingService, callerIDs
}

// SanitizeLogValue removes control characters including CR/LF to prevent log forging.
func SanitizeLogValue(raw string) string {
	cleaned := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return '_'
		}
		return r
	}, raw)
	cleaned = strings.ReplaceAll(cleaned, "\r", "_")
	return strings.ReplaceAll(cleaned, "\n", "_")
}

// TrustedCallerSet normalizes a list of trusted service names/IDs.
func TrustedCallerSet(callers []string) map[string]bool {
	if len(callers) == 0 {
		return nil
	}
	out := make(map[string]bool, len(callers))
	for _, c := range callers {
		if trimmed := strings.TrimSpace(c); trimmed != "" {
			out[trimmed] = true
		}
	}
	return out
}

// UnaryConfig configures UnaryServerInterceptor.
type UnaryConfig struct {
	Logger          *slog.Logger
	TracerProvider  trace.TracerProvider
	TrustedCallers  []string
	TrustAllCallers bool
	ResolvePeer     func(context.Context) (callingService string, verifiedIDs []string)
}

// UnaryServerInterceptor creates a trace span per gRPC call (joining incoming
// traceparent only for trusted callers and linking untrusted callers via
// trace.Link) and emits structured JSON logs for requests, refusals, and faults.
func UnaryServerInterceptor(cfg UnaryConfig) grpc.UnaryServerInterceptor {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	tp := cfg.TracerProvider
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	tracer := tp.Tracer(InstrumentationScope)
	trusted := TrustedCallerSet(cfg.TrustedCallers)
	resolvePeer := cfg.ResolvePeer
	if resolvePeer == nil {
		resolvePeer = ExtractVerifiedPeer
	}

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		method := SanitizeLogValue(info.FullMethod)
		requestID := extractRequestID(ctx)
		outcome := &RequestOutcome{}
		ctx = WithRequestOutcome(ctx, outcome)

		callingSvc, verifiedIDs := resolvePeer(ctx)
		SetVerifiedCaller(ctx, callingSvc, verifiedIDs...)
		isTrusted := cfg.TrustAllCallers || isTrustedCaller(trusted, callingSvc, verifiedIDs)

		ctx, span, callerTraceID := startGRPCSpan(ctx, tracer, method, callingSvc, requestID, isTrusted)
		resp, err := handler(ctx, req)

		code := status.Code(err)
		resultCode := codeToResult(code)
		refusalReason, faultCause, snapSvc, snapIDs := outcome.snapshot()

		if err != nil {
			if IsFaultCode(code) && faultCause == "" {
				faultCause = SanitizeLogValue(status.Convert(err).Message())
			} else if !IsFaultCode(code) && refusalReason == "" {
				refusalReason = RefusalReasonForCode(code)
			}
		}

		attrs := []attribute.KeyValue{
			attribute.String("rpc.response.status_code", resultCode),
		}
		if refusalReason != "" {
			attrs = append(attrs, attribute.String("refusal.reason_code", refusalReason))
		}
		span.SetAttributes(attrs...)
		if faultCause != "" {
			span.SetStatus(otelcodes.Error, faultCause)
		}
		span.End()

		logOutcome(ctx, logger, method, resultCode, time.Since(start), span.SpanContext().TraceID().String(), callerTraceID, requestID, snapSvc, snapIDs, refusalReason, faultCause)
		return resp, err
	}
}

func startGRPCSpan(ctx context.Context, tracer trace.Tracer, method, callingSvc, requestID string, trusted bool) (context.Context, trace.Span, string) {
	md, _ := metadata.FromIncomingContext(ctx)
	extracted := propagation.TraceContext{}.Extract(ctx, metadataCarrier{md: md})
	remoteSC := trace.SpanContextFromContext(extracted)

	var callerTraceID string
	if remoteSC.IsValid() && remoteSC.HasTraceID() {
		callerTraceID = remoteSC.TraceID().String()
	}

	attrs := []attribute.KeyValue{
		attribute.String("rpc.system", "grpc"),
		attribute.String("rpc.method", method),
		attribute.String("request.id", requestID),
	}
	if callingSvc != "" {
		attrs = append(attrs, attribute.String("calling.service", callingSvc))
	}
	if callerTraceID != "" {
		attrs = append(attrs,
			attribute.String("caller.trace_id", callerTraceID),
			attribute.Bool("caller.trace_trusted", trusted),
		)
	}

	opts := []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attrs...),
	}
	parentCtx := ctx
	switch {
	case remoteSC.IsValid() && trusted:
		parentCtx = extracted
	case remoteSC.IsValid() && !trusted:
		opts = append(opts, trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remoteSC}))
	default:
		opts = append(opts, trace.WithNewRoot())
	}
	ctx, span := tracer.Start(parentCtx, method, opts...)
	return ctx, span, callerTraceID
}

func logOutcome(
	ctx context.Context,
	logger *slog.Logger,
	method, resultCode string,
	duration time.Duration,
	traceID, callerTraceID, requestID, callingSvc string,
	verifiedIDs []string,
	refusalReason, faultCause string,
) {
	if verifiedIDs == nil {
		verifiedIDs = []string{}
	}
	if faultCause != "" {
		logger.ErrorContext(ctx, "request_error",
			"method", method,
			"result_code", resultCode,
			"cause", faultCause,
			"trace_id", traceID,
			"request_id", requestID,
			"calling_service", callingSvc,
			"verified_caller_ids", verifiedIDs,
		)
	} else if refusalReason != "" {
		logger.WarnContext(ctx, "refusal",
			"method", method,
			"result_code", resultCode,
			"reason_code", refusalReason,
			"trace_id", traceID,
			"request_id", requestID,
			"calling_service", callingSvc,
			"verified_caller_ids", verifiedIDs,
		)
	}

	attrs := []any{
		"method", method,
		"result_code", resultCode,
		"duration_ms", duration.Milliseconds(),
		"trace_id", traceID,
		"request_id", requestID,
		"calling_service", callingSvc,
		"verified_caller_ids", verifiedIDs,
	}
	if callerTraceID != "" && callerTraceID != traceID {
		attrs = append(attrs, "caller_trace_id", callerTraceID)
	}
	logger.InfoContext(ctx, "request", attrs...)
}

// ExtractVerifiedPeer extracts verified mTLS peer identities from ctx (never IPs or secrets).
func ExtractVerifiedPeer(ctx context.Context) (string, []string) {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.AuthInfo == nil {
		return "", nil
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return "", nil
	}
	return identitiesFromCert(tlsInfo.State.VerifiedChains[0][0])
}

func identitiesFromCert(cert *x509.Certificate) (string, []string) {
	var ids []string
	var primary string
	for _, u := range cert.URIs {
		s := u.String()
		ids = append(ids, s)
		if primary == "" {
			primary = s
		}
	}
	for _, dns := range cert.DNSNames {
		ids = append(ids, dns)
		if primary == "" {
			primary = dns
		}
	}
	if cert.Subject.CommonName != "" {
		ids = append(ids, cert.Subject.CommonName)
		if primary == "" {
			primary = cert.Subject.CommonName
		}
	}
	return SanitizeLogValue(primary), ids
}

// RefusalReasonForCode converts a gRPC client/policy error code into a fixed reason code.
func RefusalReasonForCode(c codes.Code) string {
	switch c {
	case codes.InvalidArgument:
		return "invalid_argument"
	case codes.NotFound:
		return "not_found"
	case codes.AlreadyExists:
		return "already_exists"
	case codes.PermissionDenied:
		return "permission_denied"
	case codes.Unauthenticated:
		return "unauthenticated"
	case codes.FailedPrecondition:
		return "failed_precondition"
	case codes.ResourceExhausted:
		return "resource_exhausted"
	default:
		return "request_refused"
	}
}

// IsFaultCode reports whether c indicates a fault internal to the service or its backend.
func IsFaultCode(c codes.Code) bool {
	switch c {
	case codes.Unknown, codes.DeadlineExceeded, codes.Unimplemented, codes.Internal, codes.Unavailable, codes.DataLoss:
		return true
	default:
		return false
	}
}

func codeToResult(c codes.Code) string {
	if c == codes.OK {
		return "ok"
	}
	return strings.ToLower(c.String())
}

func isTrustedCaller(trusted map[string]bool, callingSvc string, verifiedIDs []string) bool {
	if len(trusted) == 0 {
		return false
	}
	if callingSvc != "" && trusted[callingSvc] {
		return true
	}
	for _, id := range verifiedIDs {
		if trusted[id] {
			return true
		}
	}
	return false
}

func extractRequestID(ctx context.Context) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		for _, v := range md.Get(requestIDHeader) {
			if isValidToken(v, maxRequestIDLen) {
				return v
			}
		}
	}
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func isValidToken(s string, maxLen int) bool {
	if s == "" || len(s) > maxLen {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '.' || c == '_' || c == ':' || c == '/' {
			continue
		}
		return false
	}
	return true
}

type metadataCarrier struct {
	md metadata.MD
}

func (m metadataCarrier) Get(key string) string {
	vals := m.md.Get(key)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func (m metadataCarrier) Set(key, val string) {
	m.md.Set(key, val)
}

func (m metadataCarrier) Keys() []string {
	out := make([]string, 0, len(m.md))
	for k := range m.md {
		out = append(out, k)
	}
	return out
}
