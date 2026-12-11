package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestTraceparentParseAndFormat(t *testing.T) {
	in := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	tc, ok := ParseTraceparent(in)
	if !ok {
		t.Fatalf("expected valid traceparent")
	}
	if tc.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || tc.SpanID != "00f067aa0ba902b7" || !tc.Sampled {
		t.Fatalf("unexpected parsed TraceContext: %+v", tc)
	}
	if got := FormatTraceparent(tc); got != in {
		t.Fatalf("expected %q, got %q", in, got)
	}
	if _, ok := ParseTraceparent("invalid-header"); ok {
		t.Fatal("expected invalid traceparent to fail")
	}
}

func TestStructuredJSONLoggerIncludesCorrelationFields(t *testing.T) {
	var buf bytes.Buffer
	logger := NewJSONLogger(&buf, "webhook-ingestor", "sha-1", "build-9")
	ctx := WithTraceContext(context.Background(), TraceContext{
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
		SpanID:  "00f067aa0ba902b7",
		Sampled: true,
	})
	LogWithEvent(ctx, logger, "evt-99", "idem-99").Info("event enqueued")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("expected valid JSON log line, got %v (%q)", err, buf.String())
	}
	for k, want := range map[string]string{
		"trace_id":        "4bf92f3577b34da6a3ce929d0e0e4736",
		"event_id":        "evt-99",
		"idempotency_key": "idem-99",
		"git_sha":         "sha-1",
		"build_id":        "build-9",
	} {
		if entry[k] != want {
			t.Fatalf("expected %s=%q, got %v", k, want, entry[k])
		}
	}
}

func TestMetricsPrometheusOutputAndOTLPExport(t *testing.T) {
	m := NewMetrics(64)
	m.IncReceived("accepted")
	m.IncProcessed("succeeded")
	m.IncSignatureFailure("mismatch")
	m.IncStoreError("put")
	m.SetDLQDepth(2)
	m.SetQueueDepth(5)
	m.ObserveDuration(0.042)

	out := m.RenderPrometheus()
	for _, want := range []string{
		`webhook_events_received_total{status="accepted"} 1`,
		`webhook_events_processed_total{outcome="succeeded"} 1`,
		`webhook_signature_failures_total{reason="mismatch"} 1`,
		`webhook_store_errors_total{operation="put"} 1`,
		`webhook_dlq_depth 2`,
		`webhook_worker_queue_depth 5`,
		`webhook_worker_queue_capacity 64`,
		`webhook_processing_duration_seconds_count 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected metrics output to contain %q, got:\n%s", want, out)
		}
	}

	var receivedOTLP atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/traces" {
			receivedOTLP.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tracer := NewTracer("webhook-ingestor", srv.URL)
	ctx, end := tracer.StartSpan(context.Background(), "webhook.ingest", map[string]string{"event.id": "evt-1"})
	_ = ctx
	end(nil)
	if err := tracer.Shutdown(context.Background()); err != nil {
		t.Fatalf("tracer shutdown failed: %v", err)
	}
	if !receivedOTLP.Load() {
		t.Fatal("expected OTLP/HTTP trace export to /v1/traces")
	}
}

func TestTracerCapsRecordedAndPendingSpans(t *testing.T) {
	tracer := NewTracer("webhook-ingestor", "http://127.0.0.1:4318")
	const totalSpans = 620
	for i := 0; i < totalSpans; i++ {
		_, end := tracer.StartSpan(context.Background(), fmt.Sprintf("span-%d", i), nil)
		end(nil)
	}

	tracer.mu.Lock()
	recordedLen := len(tracer.recorded)
	pendingLen := len(tracer.pending)
	firstPending := tracer.pending[0].Name
	lastPending := tracer.pending[pendingLen-1].Name
	tracer.mu.Unlock()

	if recordedLen != maxBufferedSpans {
		t.Fatalf("expected recorded spans capped at %d, got %d", maxBufferedSpans, recordedLen)
	}
	if pendingLen != maxBufferedSpans {
		t.Fatalf("expected pending spans capped at %d, got %d", maxBufferedSpans, pendingLen)
	}
	wantFirst := fmt.Sprintf("span-%d", totalSpans-maxBufferedSpans)
	wantLast := fmt.Sprintf("span-%d", totalSpans-1)
	if firstPending != wantFirst || lastPending != wantLast {
		t.Fatalf("expected oldest spans evicted (first=%q last=%q), got first=%q last=%q", wantFirst, wantLast, firstPending, lastPending)
	}
}
