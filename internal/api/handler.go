package api

import (
	"crypto/subtle"
	"encoding/json"
	"log"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/GuruProger/trending-topk/internal/storage"
)

type Handler struct {
	storage  storage.TrendingStorage
	apiToken string
}

// Option настраивает Handler.
type Option func(*Handler)

// WithAPIToken включает обязательную авторизацию Bearer-токеном
// для изменения стоп-листа (POST/DELETE). Пустой токен отключает проверку.
func WithAPIToken(token string) Option {
	return func(h *Handler) {
		h.apiToken = token
	}
}

func NewHandler(store storage.TrendingStorage, opts ...Option) *Handler {
	h := &Handler{storage: store}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Get("/api/v1/trending", h.getTrending)
	r.Get("/health", h.healthCheck)

	// Регистрируем эндпоинты стоп-листа как со слешем на конце, так и без него.
	for _, pattern := range []string{"/api/v1/stoplist/", "/api/v1/stoplist"} {
		r.Get(pattern, h.getStopList)
		r.Post(pattern, h.withWriteAuth(h.addToStopList))
		r.Delete(pattern, h.withWriteAuth(h.removeFromStopList))
	}
}

func (h *Handler) healthCheck(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("OK")); err != nil {
		log.Printf("Ошибка записи health check ответа: %v", err)
	}
}

// withWriteAuth проверяет Bearer-токен, если он сконфигурирован,
// и возвращает единый JSON-ответ 401 при ошибке авторизации.
func (h *Handler) withWriteAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.apiToken != "" {
			const prefix = "Bearer "
			header := r.Header.Get("Authorization")
			token := strings.TrimPrefix(header, prefix)
			if !strings.HasPrefix(header, prefix) ||
				subtle.ConstantTimeCompare([]byte(token), []byte(h.apiToken)) != 1 {
				writeJSONError(w, http.StatusUnauthorized, "Unauthorized")
				return
			}
		}
		next(w, r)
	}
}

// writeJSONError пишет единый формат ошибки: {"error": "..."}.
func writeJSONError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]string{"error": message}); err != nil {
		log.Printf("Ошибка кодирования JSON ошибки: %v", err)
	}
}
