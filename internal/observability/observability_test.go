package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestNewLogger_JSONAndLevels(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger("debug", &buf)

	logger.Debug("debug message", "key", "value")
	logger.Info("info message")

	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	require.Len(t, lines, 2)

	var first map[string]any
	require.NoError(t, json.Unmarshal(lines[0], &first))
	assert.Equal(t, "debug message", first["msg"])
	assert.Equal(t, "DEBUG", first["level"])
	assert.Equal(t, "value", first["key"])

	var second map[string]any
	require.NoError(t, json.Unmarshal(lines[1], &second))
	assert.Equal(t, "INFO", second["level"])
}

func TestNewLogger_UnknownLevelDefaultsToInfo(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger("verbose", &buf)

	logger.Debug("hidden")
	logger.Info("visible")

	assert.NotContains(t, buf.String(), "hidden")
	assert.Contains(t, buf.String(), "visible")
}

func TestNewLogger_NilWriterUsesStderr(t *testing.T) {
	logger := NewLogger("info", nil)
	require.NotNil(t, logger)
	logger.Info("stderr smoke")
}

func TestParseLogLevel(t *testing.T) {
	assert.Equal(t, slog.LevelDebug, ParseLogLevel(" DEBUG "))
	assert.Equal(t, slog.LevelInfo, ParseLogLevel("info"))
	assert.Equal(t, slog.LevelWarn, ParseLogLevel("warn"))
	assert.Equal(t, slog.LevelError, ParseLogLevel("error"))
	assert.Equal(t, slog.LevelInfo, ParseLogLevel("unknown"))
}

func TestNormalizeTracesEndpoint(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{"http://localhost:4318", "http://localhost:4318/v1/traces", false},
		{"https://collector.example/", "https://collector.example/v1/traces", false},
		{"http://localhost:4318/custom/path", "http://localhost:4318/custom/path", false},
		{"http://localhost:4318/v1/traces", "http://localhost:4318/v1/traces", false},
		{"localhost:4318", "", true},
		{"ftp://localhost:4318", "", true},
		{"http://", "", true},
	}

	for _, tc := range cases {
		got, err := normalizeTracesEndpoint(tc.in)
		if tc.wantErr {
			assert.Error(t, err, tc.in)
			continue
		}
		require.NoError(t, err, tc.in)
		assert.Equal(t, tc.want, got, tc.in)
	}
}

func TestSetupTracing_DisabledWithoutEndpoint(t *testing.T) {
	shutdown, err := SetupTracing(context.Background(), TracingConfig{ServiceName: "test"})
	require.NoError(t, err)
	require.NotNil(t, shutdown)
	require.NoError(t, shutdown(context.Background()))
}

func TestSetupTracing_InvalidEndpoint(t *testing.T) {
	_, err := SetupTracing(context.Background(), TracingConfig{Endpoint: "not-a-url"})
	require.Error(t, err)
}

func TestSetupTracing_ExportsSpansAndShutsDown(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			http.NotFound(w, r)
			return
		}
		requests.Add(1)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	shutdown, err := SetupTracing(context.Background(), TracingConfig{
		ServiceName: "trending-topk-test",
		Endpoint:    srv.URL,
		SampleRatio: 1,
	})
	require.NoError(t, err)
	defer otel.SetTracerProvider(noop.NewTracerProvider())

	_, span := otel.Tracer("test").Start(context.Background(), "operation")
	span.End()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, shutdown(ctx))

	assert.GreaterOrEqual(t, requests.Load(), int32(1))
}
