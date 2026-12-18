package api_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/api"
	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/observability"
	"github.com/GuruProger/trending-topk/internal/storage"
)

func newRouterWithMiddleware(loggerBuffer *bytes.Buffer, logLevel string, opts ...api.Option) chi.Router {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	logger := observability.NewLogger(logLevel, loggerBuffer)
	handler := api.NewHandler(store, opts...)

	r := chi.NewRouter()
	r.Use(api.RequestID)
	r.Use(api.RequestLogger(logger))
	r.Use(api.Recoverer(logger))
	r.Use(api.MetricsMiddleware)
	handler.RegisterRoutes(r)
	return r
}

func serveWithHeaders(r http.Handler, method, target string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func decodeLogs(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var logs []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var rec map[string]any
		require.NoError(t, json.Unmarshal(line, &rec), string(line))
		logs = append(logs, rec)
	}
	return logs
}

func findLog(logs []map[string]any, msg string) (map[string]any, bool) {
	for _, rec := range logs {
		if rec["msg"] == msg {
			return rec, true
		}
	}
	return nil, false
}

func TestRequestID_GeneratedAndIncludedInErrorJSON(t *testing.T) {
	var buf bytes.Buffer
	r := newRouterWithMiddleware(&buf, "debug")

	w := serve(r, http.MethodGet, "/api/v1/trending?limit=bad", "")

	require.Equal(t, http.StatusBadRequest, w.Code)
	id := w.Header().Get(api.RequestIDHeader)
	require.NotEmpty(t, id)
	assert.Len(t, id, 32)
	assert.Equal(t, id, w.Header().Get(api.RequestIDHeader))

	var body map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	assert.Equal(t, "Invalid limit parameter", body["error"])
	assert.Equal(t, id, body["request_id"])

	logs := decodeLogs(t, &buf)
	rec, ok := findLog(logs, "http request")
	require.True(t, ok, "должна быть запись о HTTP-запросе")
	assert.Equal(t, id, rec["request_id"])
	assert.Equal(t, "GET", rec["method"])
	assert.Equal(t, "/api/v1/trending", rec["path"])
	assert.Equal(t, "/api/v1/trending", rec["route"])
	assert.Equal(t, float64(http.StatusBadRequest), rec["status"])
	assert.Contains(t, rec, "duration_ms")
}

func TestRequestID_ValidIncomingAcceptedInvalidReplaced(t *testing.T) {
	r := newRouterWithMiddleware(nil, "error")

	w := serveWithHeaders(r, http.MethodGet, "/health", map[string]string{
		api.RequestIDHeader: "client-REQ_123.abc:9",
	})
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "client-REQ_123.abc:9", w.Header().Get(api.RequestIDHeader))

	invalidIDs := []string{
		strings.Repeat("a", 65),
		"has space",
		"semi;colon",
		"path/slash",
		"bad<script>",
	}
	for _, bad := range invalidIDs {
		t.Run(fmt.Sprintf("invalid_%d", len(bad)), func(t *testing.T) {
			w := serveWithHeaders(r, http.MethodGet, "/health", map[string]string{
				api.RequestIDHeader: bad,
			})
			require.Equal(t, http.StatusOK, w.Code)
			got := w.Header().Get(api.RequestIDHeader)
			assert.NotEqual(t, bad, got)
			assert.Len(t, got, 32)
		})
	}
}

func TestRequestLogger_DebugForServicePaths(t *testing.T) {
	var buf bytes.Buffer
	r := newRouterWithMiddleware(&buf, "debug")

	w := serve(r, http.MethodGet, "/health", "")
	require.Equal(t, http.StatusOK, w.Code)
	logs := decodeLogs(t, &buf)
	rec, ok := findLog(logs, "http request")
	require.True(t, ok)
	assert.Equal(t, "DEBUG", rec["level"])
	assert.Equal(t, "/health", rec["path"])

	// На уровне info служебный запрос не логируется.
	buf.Reset()
	rInfo := newRouterWithMiddleware(&buf, "info")
	w = serve(rInfo, http.MethodGet, "/health", "")
	require.Equal(t, http.StatusOK, w.Code)
	assert.Empty(t, strings.TrimSpace(buf.String()))

	// На уровне warn отключаются и бизнес access-логи (важно для throughput).
	buf.Reset()
	rWarn := newRouterWithMiddleware(&buf, "warn")
	w = serve(rWarn, http.MethodGet, "/api/v1/trending", "")
	require.Equal(t, http.StatusOK, w.Code)
	assert.Empty(t, strings.TrimSpace(buf.String()))
}

func TestRecoverer_PanicReturnsJSON500AndLogsStack(t *testing.T) {
	var buf bytes.Buffer
	logger := observability.NewLogger("debug", &buf)
	r := chi.NewRouter()
	r.Use(api.RequestID)
	r.Use(api.RequestLogger(logger))
	r.Use(api.Recoverer(logger))
	r.Get("/panic", func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	})

	w := serve(r, http.MethodGet, "/panic", "")

	require.Equal(t, http.StatusInternalServerError, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	id := w.Header().Get(api.RequestIDHeader)
	require.NotEmpty(t, id)

	var body map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	assert.Equal(t, "Internal server error", body["error"])
	assert.Equal(t, id, body["request_id"])

	logs := decodeLogs(t, &buf)
	panicLog, ok := findLog(logs, "panic при обработке HTTP запроса")
	require.True(t, ok)
	assert.Equal(t, id, panicLog["request_id"])
	assert.Equal(t, "boom", panicLog["panic"])
	assert.Contains(t, panicLog["stack"], "goroutine")

	requestLog, ok := findLog(logs, "http request")
	require.True(t, ok)
	assert.Equal(t, "ERROR", requestLog["level"])
	assert.Equal(t, float64(http.StatusInternalServerError), requestLog["status"])
}

func TestRecoverer_DoesNotOverwriteStartedResponse(t *testing.T) {
	var buf bytes.Buffer
	logger := observability.NewLogger("debug", &buf)
	r := chi.NewRouter()
	r.Use(api.RequestID)
	r.Use(api.Recoverer(logger))
	r.Get("/partial", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("partial"))
		panic("late")
	})

	w := serve(r, http.MethodGet, "/partial", "")

	assert.Equal(t, http.StatusAccepted, w.Code)
	assert.Equal(t, "partial", w.Body.String())
	logs := decodeLogs(t, &buf)
	_, ok := findLog(logs, "panic при обработке HTTP запроса")
	assert.True(t, ok)
}

func TestCORS_Wildcard(t *testing.T) {
	r := chi.NewRouter()
	r.Use(api.CORS("*"))
	r.Get("/x", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	w := serveWithHeaders(r, http.MethodGet, "/x", map[string]string{"Origin": "https://any.example"})
	require.Equal(t, http.StatusNoContent, w.Code)
	assert.Equal(t, "*", w.Header().Get("Access-Control-Allow-Origin"))
	assert.Equal(t, api.RequestIDHeader, w.Header().Get("Access-Control-Expose-Headers"))

	w = serveWithHeaders(r, http.MethodOptions, "/x", map[string]string{
		"Origin":                        "https://any.example",
		"Access-Control-Request-Method": "POST",
	})
	require.Equal(t, http.StatusNoContent, w.Code)
	assert.Equal(t, "*", w.Header().Get("Access-Control-Allow-Origin"))
	assert.Contains(t, w.Header().Get("Access-Control-Allow-Methods"), "POST")
	assert.Contains(t, w.Header().Get("Access-Control-Allow-Headers"), "Authorization")
	assert.Equal(t, "300", w.Header().Get("Access-Control-Max-Age"))
}

func TestCORS_ExactOriginsAndRejectedPreflight(t *testing.T) {
	r := chi.NewRouter()
	r.Use(api.RequestID)
	r.Use(api.CORS(" https://a.example , https://b.example "))
	r.Get("/x", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// Разрешённый origin получает точный ACAO и Vary.
	w := serveWithHeaders(r, http.MethodGet, "/x", map[string]string{"Origin": "https://b.example"})
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "https://b.example", w.Header().Get("Access-Control-Allow-Origin"))
	assert.Contains(t, w.Header().Values("Vary"), "Origin")

	// Неразрешённый origin на обычный запрос не получает CORS-заголовков.
	w = serveWithHeaders(r, http.MethodGet, "/x", map[string]string{"Origin": "https://evil.example"})
	require.Equal(t, http.StatusOK, w.Code)
	assert.Empty(t, w.Header().Get("Access-Control-Allow-Origin"))

	// Preflight с неразрешённым origin отклоняется JSON 403.
	w = serveWithHeaders(r, http.MethodOptions, "/x", map[string]string{
		"Origin":                        "https://evil.example",
		"Access-Control-Request-Method": "GET",
	})
	require.Equal(t, http.StatusForbidden, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var body map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	assert.Equal(t, "CORS origin not allowed", body["error"])
	assert.NotEmpty(t, body["request_id"])
}

func TestCORS_NoOriginAndDisabled(t *testing.T) {
	r := chi.NewRouter()
	r.Use(api.CORS("*"))
	r.Get("/x", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	w := serve(r, http.MethodGet, "/x", "")
	require.Equal(t, http.StatusOK, w.Code)
	assert.Empty(t, w.Header().Get("Access-Control-Allow-Origin"))

	// Пустая настройка и строка из разделителей отключают CORS полностью.
	for _, cfg := range []string{"", " , "} {
		called := false
		next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
			w.WriteHeader(http.StatusTeapot)
		})
		h := api.CORS(cfg)(next)
		w := serveWithHeaders(h, http.MethodOptions, "/x", map[string]string{
			"Origin":                        "https://a.example",
			"Access-Control-Request-Method": "GET",
		})
		assert.True(t, called, cfg)
		assert.Equal(t, http.StatusTeapot, w.Code)
		assert.Empty(t, w.Header().Get("Access-Control-Allow-Origin"))
	}
}

func TestMetricsMiddleware_BusinessAndExcludedPaths(t *testing.T) {
	r := chi.NewRouter()
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	handler := api.NewHandler(store)
	r.Use(api.MetricsMiddleware)
	handler.RegisterRoutes(r)
	r.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })

	trendingBefore := testutil.ToFloat64(metrics.APIRequestsTotal.WithLabelValues("GET", "/api/v1/trending", "200"))
	w := serve(r, http.MethodGet, "/api/v1/trending", "")
	require.Equal(t, http.StatusOK, w.Code)
	trendingAfter := testutil.ToFloat64(metrics.APIRequestsTotal.WithLabelValues("GET", "/api/v1/trending", "200"))
	assert.Equal(t, trendingBefore+1, trendingAfter)

	// Служебные пути не попадают в бизнес-метрики.
	healthW := serve(r, http.MethodGet, "/health", "")
	require.Equal(t, http.StatusOK, healthW.Code)
	assert.Zero(t, testutil.ToFloat64(metrics.APIRequestsTotal.WithLabelValues("GET", "/health", "200")))

	openAPIW := serve(r, http.MethodGet, "/openapi.yaml", "")
	require.Equal(t, http.StatusOK, openAPIW.Code)
	assert.Zero(t, testutil.ToFloat64(metrics.APIRequestsTotal.WithLabelValues("GET", "/openapi.yaml", "200")))

	metricsW := serve(r, http.MethodGet, "/metrics", "")
	require.Equal(t, http.StatusOK, metricsW.Code)
	assert.Zero(t, testutil.ToFloat64(metrics.APIRequestsTotal.WithLabelValues("GET", "/metrics", "200")))

	// Неизвестный путь маркируется фиксированным "unmatched", а не сырым URL.
	unmatchedBefore := testutil.ToFloat64(metrics.APIRequestsTotal.WithLabelValues("GET", "unmatched", "404"))
	rawPath := "/not-found-" + fmt.Sprint(time.Now().UnixNano())
	notFoundW := serve(r, http.MethodGet, rawPath, "")
	require.Equal(t, http.StatusNotFound, notFoundW.Code)
	unmatchedAfter := testutil.ToFloat64(metrics.APIRequestsTotal.WithLabelValues("GET", "unmatched", "404"))
	assert.Equal(t, unmatchedBefore+1, unmatchedAfter)

	mfs, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != "trending_api_requests_total" {
			continue
		}
		for _, metric := range mf.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "path" {
					assert.NotEqual(t, rawPath, label.GetValue(), "сырой URL не должен попадать в метку path")
				}
			}
		}
	}
}

func TestMetricsMiddleware_InFlightGauge(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	r := chi.NewRouter()
	r.Use(api.MetricsMiddleware)
	r.Get("/slow", func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusNoContent)
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest(http.MethodGet, "/slow", nil)
		r.ServeHTTP(httptest.NewRecorder(), req)
	}()

	<-entered
	assert.Equal(t, 1.0, testutil.ToFloat64(metrics.APIInFlightRequests))
	close(release)
	<-done
	assert.Equal(t, 0.0, testutil.ToFloat64(metrics.APIInFlightRequests))
}

func TestOpenAPISpecEndpoint(t *testing.T) {
	r := newRouterWithMiddleware(nil, "error")

	w := serve(r, http.MethodGet, "/openapi.yaml", "")

	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/yaml", w.Header().Get("Content-Type"))
	body := w.Body.String()
	assert.Contains(t, body, "openapi: 3.1.0")
	assert.Contains(t, body, "/api/v1/trending")
	assert.Contains(t, body, "X-Request-ID")
}

func TestRegisterPprof_WithAndWithoutAuth(t *testing.T) {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)

	t.Run("public without auth", func(t *testing.T) {
		h := api.NewHandler(store)
		r := chi.NewRouter()
		h.RegisterRoutes(r)
		h.RegisterPprof(r)

		w := serve(r, http.MethodGet, "/debug/pprof/", "")
		require.Equal(t, http.StatusOK, w.Code)
		assert.Contains(t, w.Body.String(), "pprof")
	})

	t.Run("write token protects pprof", func(t *testing.T) {
		h := api.NewHandler(store, api.WithAPIToken("secret"))
		r := chi.NewRouter()
		r.Use(api.RequestID)
		h.RegisterRoutes(r)
		h.RegisterPprof(r)

		w := serve(r, http.MethodGet, "/debug/pprof/", "")
		require.Equal(t, http.StatusUnauthorized, w.Code)

		w = serveWithAuth(r, http.MethodGet, "/debug/pprof/", "", "Bearer secret")
		require.Equal(t, http.StatusOK, w.Code)
	})

	t.Run("read-only token fails closed for pprof", func(t *testing.T) {
		h := api.NewHandler(store, api.WithReadTokenRotation("read-token", ""))
		r := chi.NewRouter()
		h.RegisterRoutes(r)
		h.RegisterPprof(r)

		w := serveWithAuth(r, http.MethodGet, "/debug/pprof/", "", "Bearer read-token")
		require.Equal(t, http.StatusUnauthorized, w.Code)
	})
}
