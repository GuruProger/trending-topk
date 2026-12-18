package api

import (
	"runtime"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
)

// RegisterPprof подключает /debug/pprof/* и включает профилирование mutex/block.
// Если настроена авторизация, доступ к профилировщику требует write-токен.
func (h *Handler) RegisterPprof(r chi.Router) {
	runtime.SetMutexProfileFraction(5)
	runtime.SetBlockProfileRate(1)

	r.Group(func(pr chi.Router) {
		if h.hasAnyAuth() {
			pr.Use(h.writeAuthMiddleware)
		}
		pr.Mount("/debug", chimiddleware.Profiler())
	})
}
