# Upgrade guide

## v0.5.3

### Opt-in OpenTelemetry observability (`OTEL_*`, `QUOTA_TRACE_TRUSTED_CALLERS`, `QUOTA_TRACE_TRUST_ALL_CALLERS`)

No breaking changes or storage migrations are required.

- **Defaults:** OTLP trace, metric, and log export remain **off by default**. Standard `OTEL_*` environment variables (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_SDK_DISABLED`) opt into OTLP export. Configured endpoints must use `http://` or `https://` without query strings, fragments, or userinfo.
- **Structured `stdout` JSON logs:** Logs continue writing JSON to `stdout`. Requests emit a `request` line (`method`, `result_code`, `duration_ms`, `trace_id`, `request_id`, `calling_service`, `verified_caller_ids`), quota/client refusals emit a `refusal` line with a fixed `reason_code`, and internal faults emit a `request_error` line with `cause`. OTLP exporter errors are rate-limited to at most once per minute, and enabled providers flush up to 5s on shutdown.
- **Trusted trace propagation:** `QUOTA_TRACE_TRUSTED_CALLERS` (default empty) and `QUOTA_TRACE_TRUST_ALL_CALLERS` (default `false`) control whether an incoming `traceparent` header is joined directly or linked to a new root trace via `trace.Link`.
- **Prometheus and OTLP metrics:** `/metrics` on `QUOTA_METRICS_BIND_ADDR` keeps exposing the existing `quota_*` Prometheus series, and opt-in OTLP push exports the exact same metric names (`quota_requests_total`, `quota_request_duration_ms`, `quota_denials_total`, `quota_redis_errors_total`, `quota_idempotency_hits_total`, `quota_reservations_active`, `quota_reservations_expired_total`, `quota_leases_active`, `quota_overages_total`, `quota_event_emit_errors_total`).
