package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/api"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/storage"
)

type internalTopResponse struct {
	Queries []storage.QueryCount `json:"queries"`
	Count   int                  `json:"count"`
}

func newRouterWithHandler(h *api.Handler) chi.Router {
	r := chi.NewRouter()
	h.RegisterRoutes(r)
	h.RegisterInternalRoutes(r)
	return r
}

func TestInternalTop_ReturnsCountsAndValidatesLimit(t *testing.T) {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	now := time.Now().UnixMilli()
	store.Add(models.SearchEvent{Query: "iphone", Timestamp: now, UserID: "u1"})
	store.Add(models.SearchEvent{Query: "iphone", Timestamp: now, UserID: "u2"})
	store.Add(models.SearchEvent{Query: "pixel", Timestamp: now, UserID: "u1"})
	r := newRouterWithHandler(api.NewHandler(store))

	w := serve(r, http.MethodGet, "/internal/top?limit=10", "")
	require.Equal(t, http.StatusOK, w.Code)
	var resp internalTopResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, []storage.QueryCount{{Query: "iphone", Count: 2}, {Query: "pixel", Count: 1}}, resp.Queries)
	assert.Equal(t, 2, resp.Count)

	w = serve(r, http.MethodGet, "/internal/top", "")
	require.Equal(t, http.StatusOK, w.Code)

	for _, limit := range []string{"0", "-1", "abc"} {
		w = serve(r, http.MethodGet, "/internal/top?limit="+limit, "")
		require.Equal(t, http.StatusBadRequest, w.Code, "limit=%s", limit)
	}
}

func TestInternalTop_AuthToken(t *testing.T) {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	r := newRouterWithHandler(api.NewHandler(store, api.WithInternalToken("internal-secret")))

	w := serve(r, http.MethodGet, "/internal/top", "")
	require.Equal(t, http.StatusUnauthorized, w.Code)

	req := httptest.NewRequest(http.MethodGet, "/internal/top", nil)
	req.Header.Set("Authorization", "Bearer wrong")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusUnauthorized, rec.Code)

	req = httptest.NewRequest(http.MethodGet, "/internal/top", nil)
	req.Header.Set("Authorization", "Bearer internal-secret")
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
}

type fakeGlobalTop struct {
	entries []storage.QueryCount
	partial bool
}

func (f fakeGlobalTop) GetTopEntries(_ context.Context, limit int) ([]storage.QueryCount, bool) {
	if limit < len(f.entries) {
		return f.entries[:limit], f.partial
	}
	return f.entries, f.partial
}

func TestTrending_UsesGlobalTopProvider(t *testing.T) {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	provider := fakeGlobalTop{
		entries: []storage.QueryCount{{Query: "iphone", Count: 4}, {Query: "pixel", Count: 2}},
	}
	r := newRouterWithHandler(api.NewHandler(store, api.WithGlobalTop(provider)))
	w := serve(r, http.MethodGet, "/api/v1/trending?limit=2", "")
	require.Equal(t, http.StatusOK, w.Code)
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, []any{"iphone", "pixel"}, resp["queries"])
	assert.NotContains(t, resp, "partial")

	provider.partial = true
	r = newRouterWithHandler(api.NewHandler(store, api.WithGlobalTop(provider)))
	w = serve(r, http.MethodGet, "/api/v1/trending?limit=1", "")
	require.Equal(t, http.StatusOK, w.Code)
	resp = map[string]any{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, []any{"iphone"}, resp["queries"])
	assert.Equal(t, true, resp["partial"])
}
