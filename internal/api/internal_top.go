package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/GuruProger/trending-topk/internal/storage"
)

const (
	defaultInternalLimit = 100
	maxInternalLimit     = 10000
)

// internalAuth защищает внутренний merge-эндпоинт Bearer-токеном, если он задан.
func (h *Handler) internalAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.internalToken != "" && !requestAuthorized(r, []string{h.internalToken}) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="trending-topk-internal"`)
			writeJSONError(w, r, http.StatusUnauthorized, "Unauthorized")
			return
		}
		next(w, r)
	}
}

// getInternalTop отдаёт локальный top-K реплики (без опроса пиров), чтобы
// избежать рекурсии при сетевом merge. Используется Merger'ом других реплик.
func (h *Handler) getInternalTop(w http.ResponseWriter, r *http.Request) {
	limitStr := r.URL.Query().Get("limit")
	if limitStr == "" {
		limitStr = strconv.Itoa(defaultInternalLimit)
	}
	limit, err := strconv.Atoi(limitStr)
	if err != nil || limit < 1 {
		writeJSONError(w, r, http.StatusBadRequest, "Invalid limit parameter")
		return
	}
	if limit > maxInternalLimit {
		limit = maxInternalLimit
	}

	entries := h.storage.GetTopEntries(limit)
	if entries == nil {
		entries = []storage.QueryCount{}
	}
	response := struct {
		Queries []storage.QueryCount `json:"queries"`
		Count   int                  `json:"count"`
	}{
		Queries: entries,
		Count:   len(entries),
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		slog.Error("ошибка кодирования JSON ответа /internal/top", "error", err)
	}
}
