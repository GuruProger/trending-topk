package api

import (
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

const (
	defaultRateLimitBurst      = 200
	defaultRateLimitMaxClients = 10000
	rateLimitIdleTTL           = 10 * time.Minute
)

// RateLimitConfig настраивает token-bucket rate limiter на публичном API.
// RPS <= 0 выключает лимитирование. Лимит применяется к /api/v1/* путям;
// /health, /ready, /metrics и /openapi.yaml остаются доступными для проб.
type RateLimitConfig struct {
	RPS        float64
	Burst      int
	MaxClients int
	Now        func() time.Time
}

type rateLimitClient struct {
	tokens   float64
	last     time.Time
	lastSeen time.Time
}

type rateLimiter struct {
	rps        float64
	burst      float64
	maxClients int
	now        func() time.Time

	mu      sync.Mutex
	clients map[string]*rateLimitClient
}

// RateLimit возвращает middleware с token bucket на клиента (Bearer-токен или IP).
func RateLimit(cfg RateLimitConfig) func(http.Handler) http.Handler {
	if cfg.RPS <= 0 {
		return func(next http.Handler) http.Handler { return next }
	}
	burst := cfg.Burst
	if burst <= 0 {
		burst = defaultRateLimitBurst
	}
	maxClients := cfg.MaxClients
	if maxClients <= 0 {
		maxClients = defaultRateLimitMaxClients
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	limiter := &rateLimiter{
		rps:        cfg.RPS,
		burst:      float64(burst),
		maxClients: maxClients,
		now:        now,
		clients:    make(map[string]*rateLimitClient),
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !strings.HasPrefix(r.URL.Path, "/api/v1/") {
				next.ServeHTTP(w, r)
				return
			}
			allowed, retryAfter := limiter.allow(rateLimitKey(r))
			if !allowed {
				metrics.APIRequestsRateLimitedTotal.Inc()
				if retryAfter > 0 {
					w.Header().Set("Retry-After", strconv.FormatFloat(math.Ceil(retryAfter.Seconds()), 'f', 0, 64))
				}
				writeJSONError(w, r, http.StatusTooManyRequests, "Too Many Requests")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func (l *rateLimiter) allow(key string) (bool, time.Duration) {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()

	client, ok := l.clients[key]
	if !ok {
		if len(l.clients) >= l.maxClients && !l.evictIdleLocked(now) {
			return false, time.Second
		}
		client = &rateLimitClient{tokens: l.burst, last: now, lastSeen: now}
		l.clients[key] = client
	}

	elapsed := now.Sub(client.last).Seconds()
	if elapsed > 0 {
		client.tokens += elapsed * l.rps
		if client.tokens > l.burst {
			client.tokens = l.burst
		}
		client.last = now
	}
	client.lastSeen = now
	if client.tokens < 1 {
		missing := 1 - client.tokens
		retryAfter := time.Duration(missing / l.rps * float64(time.Second))
		return false, retryAfter
	}
	client.tokens--
	return true, 0
}

func (l *rateLimiter) evictIdleLocked(now time.Time) bool {
	cutoff := now.Add(-rateLimitIdleTTL)
	removed := 0
	for key, client := range l.clients {
		if client.lastSeen.Before(cutoff) {
			delete(l.clients, key)
			removed++
		}
	}
	if removed > 0 {
		slog.Debug("rate limiter удалил неактивных клиентов", "count", removed)
	}
	return len(l.clients) < l.maxClients
}

func rateLimitKey(r *http.Request) string {
	if token, ok := bearerToken(r); ok {
		return "token:" + token
	}
	host := r.RemoteAddr
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if host == "" {
		return "unknown"
	}
	return "ip:" + host
}
