package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/api"
	"github.com/GuruProger/trending-topk/internal/storage"
)

func newPublicOnlyRouter(t *testing.T, opts ...api.Option) chi.Router {
	t.Helper()
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	h := api.NewHandler(store, opts...)
	r := chi.NewRouter()
	h.RegisterRoutes(r)
	return r
}

func newInternalOnlyRouter(t *testing.T, opts ...api.Option) chi.Router {
	t.Helper()
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	h := api.NewHandler(store, opts...)
	r := chi.NewRouter()
	h.RegisterInternalRoutes(r)
	return r
}

func serveRouteWithToken(r http.Handler, method, target, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestRoutes_PublicRouterDoesNotServeInternalTop(t *testing.T) {
	r := newPublicOnlyRouter(t, api.WithInternalToken("internal-secret"))

	w := serveRouteWithToken(r, http.MethodGet, "/internal/top", "")
	require.Equal(t, http.StatusNotFound, w.Code)

	w = serveRouteWithToken(r, http.MethodGet, "/internal/top", "internal-secret")
	require.Equal(t, http.StatusNotFound, w.Code, "даже с корректным токеном публичный роутер не отдаёт /internal/top")

	for _, path := range []string{"/health", "/ready", "/api/v1/trending?limit=1"} {
		w = serve(r, http.MethodGet, path, "")
		require.Equal(t, http.StatusOK, w.Code, path)
	}
}

func TestRoutes_InternalRouterServesOnlyInternalRoutes(t *testing.T) {
	r := newInternalOnlyRouter(t, api.WithInternalToken("internal-secret"))

	w := serveRouteWithToken(r, http.MethodGet, "/internal/top", "")
	require.Equal(t, http.StatusUnauthorized, w.Code)

	w = serveRouteWithToken(r, http.MethodGet, "/internal/top", "wrong")
	require.Equal(t, http.StatusUnauthorized, w.Code)

	w = serveRouteWithToken(r, http.MethodGet, "/internal/top?limit=5", "internal-secret")
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var payload struct {
		Queries []storage.QueryCount `json:"queries"`
		Count   int                  `json:"count"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &payload))
	assert.Zero(t, payload.Count)
	assert.Empty(t, payload.Queries)

	w = serve(r, http.MethodGet, "/health", "")
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "OK", w.Body.String())

	w = serve(r, http.MethodGet, "/api/v1/trending?limit=1", "")
	require.Equal(t, http.StatusNotFound, w.Code, "internal-listener не обслуживает публичный API")
}

func TestRoutes_InternalRouterWithoutTokenAllowsAccess(t *testing.T) {
	r := newInternalOnlyRouter(t)

	w := serveRouteWithToken(r, http.MethodGet, "/internal/top", "")
	require.Equal(t, http.StatusOK, w.Code)
}
