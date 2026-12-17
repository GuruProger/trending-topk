package api_test

import (
	"encoding/json"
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

type stopListResponse struct {
	Words []string `json:"words"`
	Count int      `json:"count"`
}

func decodeStopList(t *testing.T, w *httptest.ResponseRecorder) stopListResponse {
	t.Helper()
	var resp stopListResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	return resp
}

func TestStopList_CRUD(t *testing.T) {
	r, store := newTestRouter()

	// Изначально список пуст.
	w := serve(r, http.MethodGet, "/api/v1/stoplist/", "")
	require.Equal(t, http.StatusOK, w.Code)
	empty := decodeStopList(t, w)
	assert.Zero(t, empty.Count)
	assert.Empty(t, empty.Words)

	// Добавление: слово обрезается по пробелам.
	w = serve(r, http.MethodPost, "/api/v1/stoplist/", `{"word":"  casino  "}`)
	require.Equal(t, http.StatusCreated, w.Code)

	w = serve(r, http.MethodGet, "/api/v1/stoplist/", "")
	require.Equal(t, http.StatusOK, w.Code)
	list := decodeStopList(t, w)
	assert.Equal(t, 1, list.Count)
	assert.Equal(t, []string{"casino"}, list.Words)

	// Слово из стоп-листа не должно попадать в топ.
	now := time.Now().UnixMilli()
	store.Add(models.SearchEvent{Query: "casino", Timestamp: now, UserID: "user-1"})
	store.Add(models.SearchEvent{Query: "allowed", Timestamp: now, UserID: "user-2"})

	w = serve(r, http.MethodGet, "/api/v1/trending", "")
	require.Equal(t, http.StatusOK, w.Code)
	top := decodeTrending(t, w)
	assert.Equal(t, []string{"allowed"}, top.Queries)

	// Удаление.
	w = serve(r, http.MethodDelete, "/api/v1/stoplist/", `{"word":"casino"}`)
	require.Equal(t, http.StatusOK, w.Code)

	w = serve(r, http.MethodGet, "/api/v1/stoplist/", "")
	require.Equal(t, http.StatusOK, w.Code)
	after := decodeStopList(t, w)
	assert.Zero(t, after.Count)
	assert.Empty(t, after.Words)
}

func TestStopList_Validation(t *testing.T) {
	r, _ := newTestRouter()

	cases := []struct {
		name   string
		method string
		body   string
	}{
		{"post empty word", http.MethodPost, `{"word":""}`},
		{"post blank word", http.MethodPost, `{"word":"   "}`},
		{"post invalid json", http.MethodPost, `{not json}`},
		{"post empty body", http.MethodPost, ``},
		{"delete empty word", http.MethodDelete, `{"word":""}`},
		{"delete invalid json", http.MethodDelete, `{not json}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := serve(r, tc.method, "/api/v1/stoplist/", tc.body)
			require.Equal(t, http.StatusBadRequest, w.Code)
		})
	}
}

func TestStopList_WorksWithoutTrailingSlash(t *testing.T) {
	r, _ := newTestRouter()

	w := serve(r, http.MethodPost, "/api/v1/stoplist", `{"word":"casino"}`)
	require.Equal(t, http.StatusCreated, w.Code)

	w = serve(r, http.MethodGet, "/api/v1/stoplist", "")
	require.Equal(t, http.StatusOK, w.Code)
	list := decodeStopList(t, w)
	assert.Equal(t, []string{"casino"}, list.Words)

	w = serve(r, http.MethodDelete, "/api/v1/stoplist", `{"word":"casino"}`)
	require.Equal(t, http.StatusOK, w.Code)
}

func TestStopList_ReturnsWordsSorted(t *testing.T) {
	r, _ := newTestRouter()

	for _, word := range []string{"spam", "ads", "casino"} {
		w := serve(r, http.MethodPost, "/api/v1/stoplist/", `{"word":"`+word+`"}`)
		require.Equal(t, http.StatusCreated, w.Code)
	}

	w := serve(r, http.MethodGet, "/api/v1/stoplist/", "")
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, []string{"ads", "casino", "spam"}, decodeStopList(t, w).Words)
}

func newRouterWithToken(token string) (chi.Router, *storage.RingBufferStorage) {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	handler := api.NewHandler(store, api.WithAPIToken(token))
	r := chi.NewRouter()
	handler.RegisterRoutes(r)
	return r, store
}

func serveWithAuth(r http.Handler, method, target, body, authHeader string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestStopList_WriteAuthWithAPIToken(t *testing.T) {
	r, _ := newRouterWithToken("s3cret")

	// GET остается публичным.
	w := serve(r, http.MethodGet, "/api/v1/stoplist/", "")
	require.Equal(t, http.StatusOK, w.Code)

	// POST без токена и с неверным токеном отклоняется.
	for _, tc := range []struct {
		name string
		auth string
	}{
		{"missing header", ""},
		{"wrong scheme", "Basic s3cret"},
		{"wrong token", "Bearer wrong"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := serveWithAuth(r, http.MethodPost, "/api/v1/stoplist/", `{"word":"spam"}`, tc.auth)
			require.Equal(t, http.StatusUnauthorized, w.Code)
			assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

			var resp map[string]string
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
			assert.Equal(t, "Unauthorized", resp["error"])
		})
	}

	// С верным токеном POST и DELETE проходят.
	w = serveWithAuth(r, http.MethodPost, "/api/v1/stoplist/", `{"word":"spam"}`, "Bearer s3cret")
	require.Equal(t, http.StatusCreated, w.Code)

	w = serve(r, http.MethodDelete, "/api/v1/stoplist/", `{"word":"spam"}`)
	require.Equal(t, http.StatusUnauthorized, w.Code)

	w = serveWithAuth(r, http.MethodDelete, "/api/v1/stoplist/", `{"word":"spam"}`, "Bearer s3cret")
	require.Equal(t, http.StatusOK, w.Code)
}

func TestStopList_BodyTooLargeRejected(t *testing.T) {
	r, _ := newTestRouter()

	body := `{"word":"` + strings.Repeat("a", 10_000) + `"}`
	w := serve(r, http.MethodPost, "/api/v1/stoplist/", body)

	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
}

func TestStopList_ValidationErrorsAreJSON(t *testing.T) {
	r, _ := newTestRouter()

	w := serve(r, http.MethodPost, "/api/v1/stoplist/", `{not json}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	var resp map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, "Некорректный JSON", resp["error"])
}
