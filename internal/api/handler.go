package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/GuruProger/trending-topk/internal/storage"
)

// GlobalTopProvider объединяет локальный top-K с репликами кластера.
type GlobalTopProvider interface {
	GetTopEntries(ctx context.Context, limit int) ([]storage.QueryCount, bool)
}

type Handler struct {
	storage       storage.TrendingStorage
	writeTokens   []string
	readTokens    []string
	globalTop     GlobalTopProvider
	internalToken string
	readyCheck    func(context.Context) error
}

// Option настраивает Handler.
type Option func(*Handler)

// WithAPIToken включает обязательную авторизацию Bearer-токеном
// для изменения стоп-листа (POST/DELETE). Пустой токен отключает проверку.
func WithAPIToken(token string) Option {
	return WithAPITokenRotation(token, "")
}

// WithAPITokenRotation задаёт текущий и предыдущий write-токены для ротации.
// На время ротации принимаются оба; пустые значения игнорируются.
func WithAPITokenRotation(current, previous string) Option {
	return func(h *Handler) {
		h.writeTokens = compactTokens(current, previous)
	}
}

// WithReadTokenRotation задаёт текущий и предыдущий read-only токены для GET стоп-листа.
// Если read-токены не заданы, чтение стоп-листа остаётся публичным (обратная совместимость).
// При заданных read-токенах валидный write-токен также даёт доступ на чтение.
func WithReadTokenRotation(current, previous string) Option {
	return func(h *Handler) {
		h.readTokens = compactTokens(current, previous)
	}
}

// WithGlobalTop включает сетевой/глобальный top-K (несколько реплик).
// Без опции GET /api/v1/trending читает локальное хранилище процесса.
func WithGlobalTop(provider GlobalTopProvider) Option {
	return func(h *Handler) {
		h.globalTop = provider
	}
}

// WithInternalToken защищает /internal/top Bearer-токеном.
// Пустой токен оставляет внутренний эндпоинт без авторизации.
func WithInternalToken(token string) Option {
	return func(h *Handler) {
		h.internalToken = strings.TrimSpace(token)
	}
}

// WithReadinessCheck задаёт проверку готовности для GET /ready (например, ping Redis).
// Пустая проверка означает: процесс запущен и готов обслуживать запросы.
func WithReadinessCheck(check func(context.Context) error) Option {
	return func(h *Handler) {
		h.readyCheck = check
	}
}

func compactTokens(tokens ...string) []string {
	result := make([]string, 0, len(tokens))
	for _, token := range tokens {
		if token = strings.TrimSpace(token); token != "" {
			result = append(result, token)
		}
	}
	return result
}

func NewHandler(store storage.TrendingStorage, opts ...Option) *Handler {
	h := &Handler{storage: store}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

// RegisterRoutes регистрирует публичные маршруты. Внутренний /internal/top
// намеренно отсутствует на публичном порту — он регистрируется отдельным
// internal-listener'ом через RegisterInternalRoutes.
func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Get("/api/v1/trending", h.getTrending)
	r.Get("/health", h.healthCheck)
	r.Get("/ready", h.readyCheckHandler)
	r.Get("/openapi.yaml", h.getOpenAPI)

	// Регистрируем эндпоинты стоп-листа как со слешем на конце, так и без него.
	for _, pattern := range []string{"/api/v1/stoplist/", "/api/v1/stoplist"} {
		r.Get(pattern, h.withReadAuth(h.getStopList))
		r.Post(pattern, h.withWriteAuth(h.addToStopList))
		r.Delete(pattern, h.withWriteAuth(h.removeFromStopList))
	}
}

// RegisterInternalRoutes регистрирует служебные маршруты для отдельного
// internal-listener'а: /internal/top (с Bearer-токеном) и /health.
func (h *Handler) RegisterInternalRoutes(r chi.Router) {
	r.Get("/internal/top", h.internalAuth(h.getInternalTop))
	r.Get("/health", h.healthCheck)
}

func (h *Handler) healthCheck(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("OK")); err != nil {
		slog.Error("ошибка записи health check ответа", "error", err)
	}
}

// readyCheckHandler проверяет готовность зависимостей (например, Redis).
// 503 означает, что под не должен получать трафик от Service/Ingress.
func (h *Handler) readyCheckHandler(w http.ResponseWriter, r *http.Request) {
	if h.readyCheck != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := h.readyCheck(ctx); err != nil {
			slog.Warn("readiness check не пройден", "error", err)
			writeJSONError(w, r, http.StatusServiceUnavailable, "Not ready")
			return
		}
	}
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("OK")); err != nil {
		slog.Error("ошибка записи ready ответа", "error", err)
	}
}

// hasAnyAuth сообщает, настроена ли авторизация хотя бы для одного вида токенов.
// Если настроен только read-токен, записи всё равно запрещены (fail-closed).
func (h *Handler) hasAnyAuth() bool {
	return len(h.writeTokens) > 0 || len(h.readTokens) > 0
}

// withWriteAuth проверяет Bearer-токен, если сконфигурирована авторизация,
// и возвращает единый JSON-ответ 401 при ошибке.
func (h *Handler) withWriteAuth(next http.HandlerFunc) http.HandlerFunc {
	return h.writeAuthMiddleware(next).ServeHTTP
}

func (h *Handler) writeAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.hasAnyAuth() && !requestAuthorized(r, h.writeTokens) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="trending-topk"`)
			writeJSONError(w, r, http.StatusUnauthorized, "Unauthorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// withReadAuth защищает чтение стоп-листа, только если настроены read-токены.
func (h *Handler) withReadAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if len(h.readTokens) > 0 {
			authorized := requestAuthorized(r, h.readTokens) ||
				(len(h.writeTokens) > 0 && requestAuthorized(r, h.writeTokens))
			if !authorized {
				w.Header().Set("WWW-Authenticate", `Bearer realm="trending-topk"`)
				writeJSONError(w, r, http.StatusUnauthorized, "Unauthorized")
				return
			}
		}
		next(w, r)
	}
}

func requestAuthorized(r *http.Request, tokens []string) bool {
	if len(tokens) == 0 {
		return false
	}
	token, ok := bearerToken(r)
	if !ok {
		return false
	}
	return tokenMatchesAny(token, tokens)
}

func bearerToken(r *http.Request) (string, bool) {
	header := r.Header.Get("Authorization")
	scheme, token, found := strings.Cut(header, " ")
	if !found || token == "" || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	return token, true
}

// tokenMatchesAny сравнивает SHA-256 хэши токенов константным по времени способом.
// Хэширование скрывает длину токена и позволяет единообразно проверять несколько токенов.
func tokenMatchesAny(token string, tokens []string) bool {
	sum := sha256.Sum256([]byte(token))
	matched := 0
	for _, candidate := range tokens {
		candidateSum := sha256.Sum256([]byte(candidate))
		matched |= subtle.ConstantTimeCompare(sum[:], candidateSum[:])
	}
	return matched == 1
}
