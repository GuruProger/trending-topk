package api

import (
	"net/http"
	"strconv"
	"time"

	chimiddleware "github.com/go-chi/chi/v5/middleware"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

// MetricsMiddleware считает количество HTTP-запросов к API.
// Ставится самым внешним в цепочке middleware, чтобы измерять полное время ответа сервера клиенту,
// включая работу всех нижележащих middleware.
func MetricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Служебные эндпоинты пропускаем без замеров
		if isServicePath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()
		metrics.APIInFlightRequests.Inc()
		defer metrics.APIInFlightRequests.Dec()

		// WrapResponseWriter из chi позволяет узнать статус-код после записи ответа.
		ww := chimiddleware.NewWrapResponseWriter(w, r.ProtoMajor)

		next.ServeHTTP(ww, r)

		// Берем паттерн роута, а не конкретный URL: для несуществующих путей
		// используем фиксированный "unmatched", чтобы не плодить метрики по URL.
		routePattern := requestRoutePattern(r)

		duration := time.Since(start).Seconds()
		status := strconv.Itoa(ww.Status())

		metrics.APIRequestDuration.WithLabelValues(r.Method, routePattern, status).Observe(duration)
		metrics.APIRequestsTotal.WithLabelValues(r.Method, routePattern, status).Inc()
	})
}
