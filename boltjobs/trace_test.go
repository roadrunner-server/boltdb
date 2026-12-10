package boltjobs

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"path/filepath"
	"testing"
	"time"

	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

type traceTestCfg struct {
	file string
}

func (c *traceTestCfg) UnmarshalKey(_ string, out any) error {
	if cfg, ok := out.(*config); ok && c.file != "" {
		cfg.File = c.file
	}

	return nil
}

func (*traceTestCfg) Has(string) bool { return true }

type traceTestPipeline struct {
	name     string
	file     string
	priority int64
}

func (p *traceTestPipeline) With(string, any)                  {}
func (p *traceTestPipeline) Name() string                      { return p.name }
func (*traceTestPipeline) Driver() string                      { return pluginName }
func (p *traceTestPipeline) Has(k string) bool                 { return k == file && p.file != "" }
func (p *traceTestPipeline) Int(_ string, d int) int           { return d }
func (p *traceTestPipeline) Bool(_ string, d bool) bool        { return d }
func (p *traceTestPipeline) Priority() int64                   { return p.priority }
func (*traceTestPipeline) Map(string, map[string]string) error { return nil }
func (*traceTestPipeline) Get(string) any                      { return nil }
func (p *traceTestPipeline) String(k, d string) string {
	if k == file && p.file != "" {
		return p.file
	}

	return d
}

type traceTestQueue struct {
	items chan jobs.Job
}

func (q *traceTestQueue) Insert(item jobs.Job) { q.items <- item }
func (*traceTestQueue) Remove(string) []jobs.Job {
	return nil
}
func (q *traceTestQueue) ExtractMin() jobs.Job { return <-q.items }
func (q *traceTestQueue) Len() uint64          { return uint64(len(q.items)) }

type traceTestMessage struct {
	id       string
	name     string
	pipeline string
	payload  []byte
	headers  map[string][]string
	priority int64
}

func (m *traceTestMessage) ID() string                   { return m.id }
func (m *traceTestMessage) GroupID() string              { return m.pipeline }
func (m *traceTestMessage) Priority() int64              { return m.priority }
func (m *traceTestMessage) Name() string                 { return m.name }
func (m *traceTestMessage) Payload() []byte              { return m.payload }
func (*traceTestMessage) Delay() int64                   { return 0 }
func (*traceTestMessage) AutoAck() bool                  { return false }
func (m *traceTestMessage) UpdatePriority(p int64)       { m.priority = p }
func (m *traceTestMessage) Headers() map[string][]string { return m.headers }
func (*traceTestMessage) Offset() int64                  { return 0 }
func (*traceTestMessage) Partition() int32               { return 0 }
func (*traceTestMessage) Topic() string                  { return "" }
func (*traceTestMessage) Metadata() string               { return "" }

func newTraceTestBoltDriver(t *testing.T, useConfig bool, tp *sdktrace.TracerProvider) (*Driver, jobs.Pipeline, *traceTestQueue) {
	t.Helper()

	dbFile := filepath.Join(t.TempDir(), "rr.db")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pipe := &traceTestPipeline{name: "mail", file: dbFile, priority: 10}
	q := &traceTestQueue{items: make(chan jobs.Job, 4)}
	cfg := &traceTestCfg{file: dbFile}

	var (
		drv *Driver
		err error
	)
	if useConfig {
		drv, err = FromConfig(t.Context(), tp, "mail", log, cfg, pipe, q)
	} else {
		drv, err = FromPipeline(t.Context(), tp, pipe, log, cfg, q)
	}
	require.NoError(t, err)

	return drv, pipe, q
}

func TestTracePropagationPushAndRoundTripActiveOTEL(t *testing.T) {
	const (
		incomingTraceIDHex = "120f8a404939b97f421a85987290fcd2"
		producerSpanIDHex  = "54c68ba15d8bc32d"
	)

	traceID, err := trace.TraceIDFromHex(incomingTraceIDHex)
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex(producerSpanIDHex)
	require.NoError(t, err)

	remoteSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})

	tests := []struct {
		name             string
		useConfig        bool
		withCallerSpan   bool
		withParentTrace  bool
		inputHeaders     map[string][]string
		extraWantHeaders map[string][]string
	}{
		{
			name:            "FromPipeline with caller span and lowercase headers",
			withCallerSpan:  true,
			withParentTrace: true,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
				"x-custom":    {"keep"},
			},
			extraWantHeaders: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
		},
		{
			name:            "FromPipeline with canonical Traceparent header",
			withCallerSpan:  true,
			withParentTrace: true,
			inputHeaders: map[string][]string{
				"Traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
			},
		},
		{
			name:         "FromPipeline without caller span still emits boltdb_push",
			inputHeaders: nil,
		},
		{
			name:           "FromConfig with caller span and nil headers",
			useConfig:      true,
			withCallerSpan: true,
			inputHeaders:   nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, pipe, q := newTraceTestBoltDriver(t, tc.useConfig, tp)

			pushCtx := t.Context()
			if tc.withParentTrace {
				pushCtx = trace.ContextWithRemoteSpanContext(pushCtx, remoteSC)
			}
			var callerSpan trace.Span
			if tc.withCallerSpan {
				pushCtx, callerSpan = tp.Tracer("jobs").Start(pushCtx, "push")
				callerSpan.End()
			}

			jobHeaders := maps.Clone(tc.inputHeaders)
			msgJob := &traceTestMessage{
				id:       "job-1",
				name:     "mail.login",
				pipeline: "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  jobHeaders,
				priority: 1,
			}
			require.NoError(t, drv.Push(pushCtx, msgJob))

			var pushSpan, boltPushSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				switch s.Name {
				case "push":
					pushSpan = s
				case "boltdb_push":
					boltPushSpan = s
				}
			}
			require.Equal(t, "boltdb_push", boltPushSpan.Name)
			if tc.withCallerSpan {
				require.Equal(t, pushSpan.SpanContext.TraceID(), boltPushSpan.SpanContext.TraceID())
				require.Equal(t, pushSpan.SpanContext.SpanID(), boltPushSpan.Parent.SpanID())
			}
			if tc.withParentTrace {
				require.Equal(t, incomingTraceIDHex, boltPushSpan.SpanContext.TraceID().String())
			}

			if jobHeaders != nil {
				wantPushHeaders := map[string][]string{
					"traceparent": {
						fmt.Sprintf("00-%s-%s-01", boltPushSpan.SpanContext.TraceID().String(), boltPushSpan.SpanContext.SpanID().String()),
					},
					"uber-trace-id": {
						fmt.Sprintf("%s:%s:0:1", boltPushSpan.SpanContext.TraceID().String(), boltPushSpan.SpanContext.SpanID().String()),
					},
				}
				maps.Copy(wantPushHeaders, tc.extraWantHeaders)
				require.Equal(t, wantPushHeaders, jobHeaders)
			}

			require.NoError(t, drv.Run(t.Context(), pipe))

			var item jobs.Job
			select {
			case item = <-q.items:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for boltdb listener item")
			}

			require.NoError(t, drv.Stop(t.Context()))

			var listenerSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				if s.Name == "boltdb_listener" {
					listenerSpan = s
				}
			}
			require.Equal(t, "boltdb_listener", listenerSpan.Name)

			expectedConsumed := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", listenerSpan.SpanContext.TraceID().String(), listenerSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", listenerSpan.SpanContext.TraceID().String(), listenerSpan.SpanContext.SpanID().String()),
				},
			}
			require.Equal(t, expectedConsumed, item.Headers())

			ctxJSON, err := item.Context()
			require.NoError(t, err)

			var parsed struct {
				Headers map[string][]string `json:"headers"`
			}
			require.NoError(t, json.Unmarshal(ctxJSON, &parsed))
			require.Equal(t, expectedConsumed, parsed.Headers)
		})
	}
}

func TestTracePropagationNonRecordingOTEL(t *testing.T) {
	const (
		incomingTraceIDHex = "120f8a404939b97f421a85987290fcd2"
		producerSpanIDHex  = "54c68ba15d8bc32d"
	)

	neverTP := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
	t.Cleanup(func() { _ = neverTP.Shutdown(context.Background()) })

	sampledExp := tracetest.NewInMemoryExporter()
	sampledTP := sdktrace.NewTracerProvider(sdktrace.WithSyncer(sampledExp))
	t.Cleanup(func() { _ = sampledTP.Shutdown(context.Background()) })

	tests := []struct {
		name         string
		useConfig    bool
		tracer       *sdktrace.TracerProvider
		inputHeaders map[string][]string
		wantHeaders  map[string][]string
	}{
		{
			name:   "FromPipeline nil tracer preserves lowercase traceparent and injects nothing",
			tracer: nil,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"x-custom":    {"keep"},
			},
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:      "FromConfig nil tracer injects nothing",
			useConfig: true,
			tracer:    nil,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
			},
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
			},
		},
		{
			name:   "never-sampled SDK tracer preserves lowercase traceparent and injects nothing",
			tracer: neverTP,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"x-custom":    {"keep"},
			},
			wantHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceIDHex + "-" + producerSpanIDHex + "-01"},
				"x-custom":    {"keep"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			drv, pipe, q := newTraceTestBoltDriver(t, tc.useConfig, tc.tracer)
			if tc.tracer == nil {
				require.Equal(t, noop.NewTracerProvider(), drv.tracer)
			}

			// Even with a sampled parent span in ctx, a noop or never-sampled driver must not inject.
			parentCtx, sp := sampledTP.Tracer("jobs").Start(t.Context(), "caller")
			sp.End()

			jobHeaders := maps.Clone(tc.inputHeaders)
			msgJob := &traceTestMessage{
				id:       "job-1",
				name:     "mail.login",
				pipeline: "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  jobHeaders,
				priority: 1,
			}
			require.NoError(t, drv.Push(parentCtx, msgJob))
			require.Equal(t, tc.wantHeaders, jobHeaders)

			require.NoError(t, drv.Run(t.Context(), pipe))

			var item jobs.Job
			select {
			case item = <-q.items:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "timed out waiting for boltdb listener item")
			}

			require.NoError(t, drv.Stop(t.Context()))
			require.Nil(t, item.Headers())
		})
	}
}
