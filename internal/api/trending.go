package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/GuruProger/trending-topk/internal/storage"
)

func (h *Handler) getTrending(w http.ResponseWriter, r *http.Request) {
	limitStr := r.URL.Query().Get("limit")
	if limitStr == "" {
		limitStr = "10"
	}

	limit, err := strconv.Atoi(limitStr)
	if err != nil || limit < 1 {
		writeJSONError(w, r, http.StatusBadRequest, "Invalid limit parameter")
		return
	}

	if limit > 100 {
		limit = 100
	}

	var (
		entries []storage.QueryCount
		partial bool
	)
	if h.globalTop != nil {
		entries, partial = h.globalTop.GetTopEntries(r.Context(), limit)
	} else {
		entries = h.storage.GetTopEntries(limit)
	}

	top := make([]string, 0, len(entries))
	for _, entry := range entries {
		top = append(top, entry.Query)
	}

	w.Header().Set("Content-Type", "application/json")

	response := struct {
		Queries []string `json:"queries"`
		Count   int      `json:"count"`
		Partial bool     `json:"partial,omitempty"`
	}{
		Queries: top,
		Count:   len(top),
		Partial: partial,
	}

	if err := json.NewEncoder(w).Encode(response); err != nil {
		slog.Error("ошибка кодирования JSON ответа", "error", err)
	}
}
