package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
