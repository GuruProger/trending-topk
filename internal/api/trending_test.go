package api_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/api"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/storage"
)

type trendingResponse struct {
	Queries []string `json:"queries"`
	Count   int      `json:"count"`
}

// newTestRouter собирает роутер так же, как cmd/server/main.go.
func newTestRouter() (chi.Router, *storage.RingBufferStorage) {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	handler := api.NewHandler(store)
	r := chi.NewRouter()
	handler.RegisterRoutes(r)
	return r, store
}

func serve(r http.Handler, method, target, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func decodeTrending(t *testing.T, w *httptest.ResponseRecorder) trendingResponse {
	t.Helper()
	var resp trendingResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	return resp
}

func TestTrendingHandler_EmptyStore(t *testing.T) {
	r, _ := newTestRouter()

	w := serve(r, http.MethodGet, "/api/v1/trending", "")

	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	resp := decodeTrending(t, w)
	assert.Empty(t, resp.Queries)
	assert.Zero(t, resp.Count)
}

func TestTrendingHandler_ReturnsTopInCountOrder(t *testing.T) {
	r, store := newTestRouter()
	now := time.Now().UnixMilli()

	// "iphone" приходит от двух разных пользователей, остальные — по одному.
	// Одинаковые пары (user_id, query) анти-бот блокирует, поэтому user_id разные.
	store.Add(models.SearchEvent{Query: "iphone", Timestamp: now, UserID: "user-1"})
	store.Add(models.SearchEvent{Query: "iphone", Timestamp: now, UserID: "user-2"})
	store.Add(models.SearchEvent{Query: "samsung", Timestamp: now, UserID: "user-1"})
	store.Add(models.SearchEvent{Query: "pixel", Timestamp: now, UserID: "user-3"})

	w := serve(r, http.MethodGet, "/api/v1/trending?limit=2", "")

	require.Equal(t, http.StatusOK, w.Code)
	resp := decodeTrending(t, w)
	// При равном count сортировка алфавитная: pixel < samsung.
	assert.Equal(t, []string{"iphone", "pixel"}, resp.Queries)
	assert.Equal(t, 2, resp.Count)
}

func TestTrendingHandler_DefaultLimitIsTen(t *testing.T) {
	r, store := newTestRouter()
	now := time.Now().UnixMilli()

	for i := 0; i < 12; i++ {
		store.Add(models.SearchEvent{
			Query:     fmt.Sprintf("query-%02d", i),
			Timestamp: now,
			UserID:    fmt.Sprintf("user-%d", i),
		})
	}

	// Без параметра limit.
	w := serve(r, http.MethodGet, "/api/v1/trending", "")
	require.Equal(t, http.StatusOK, w.Code)
	resp := decodeTrending(t, w)
	assert.Len(t, resp.Queries, 10)
	assert.Equal(t, 10, resp.Count)
	assert.Equal(t, "query-00", resp.Queries[0])

	// Пустой limit трактуется как значение по умолчанию, а не как ошибка.
	w = serve(r, http.MethodGet, "/api/v1/trending?limit=", "")
	require.Equal(t, http.StatusOK, w.Code)
	assert.Len(t, decodeTrending(t, w).Queries, 10)
}

func TestTrendingHandler_LimitIsCappedAt100(t *testing.T) {
	r, store := newTestRouter()
	now := time.Now().UnixMilli()

	for i := 0; i < 150; i++ {
		store.Add(models.SearchEvent{
			Query:     fmt.Sprintf("query-%03d", i),
			Timestamp: now,
			UserID:    fmt.Sprintf("user-%d", i),
		})
	}

	w := serve(r, http.MethodGet, "/api/v1/trending?limit=1000", "")

	require.Equal(t, http.StatusOK, w.Code)
	resp := decodeTrending(t, w)
	assert.Len(t, resp.Queries, 100, "limit больше 100 должен обрезаться, а не отдавать 400")
	assert.Equal(t, 100, resp.Count)
}

func TestTrendingHandler_InvalidLimit(t *testing.T) {
	r, _ := newTestRouter()

	for _, limit := range []string{"0", "-1", "abc", "1.5", "%20"} {
		t.Run(limit, func(t *testing.T) {
			w := serve(r, http.MethodGet, "/api/v1/trending?limit="+limit, "")

			require.Equal(t, http.StatusBadRequest, w.Code)
			assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
			var resp map[string]string
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
			assert.Equal(t, "Invalid limit parameter", resp["error"])
		})
	}
}

func TestHealthCheck(t *testing.T) {
	r, _ := newTestRouter()

	w := serve(r, http.MethodGet, "/health", "")

	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "OK", w.Body.String())
}
