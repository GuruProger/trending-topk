package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/api"
	"github.com/GuruProger/trending-topk/internal/metrics"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
}

func serveWithToken(h http.Handler, path, remoteAddr, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if remoteAddr != "" {
		req.RemoteAddr = remoteAddr
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestRateLimit_TokenBucketBurstRefillAndRetryAfter(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	h := api.RateLimit(api.RateLimitConfig{RPS: 2, Burst: 3, Now: clock.Now})(okHandler())
	const addr = "192.0.2.10:1234"

	for i := 0; i < 3; i++ {
		w := serveWithToken(h, "/api/v1/trending", addr, "")
		require.Equal(t, http.StatusOK, w.Code, "запрос #%d в пределах burst", i+1)
	}

	before := testutil.ToFloat64(metrics.APIRequestsRateLimitedTotal)
	w := serveWithToken(h, "/api/v1/trending", addr, "")
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	// Не хватает 1 токена при RPS=2 -> 0.5с, Retry-After округляется вверх до 1.
	assert.Equal(t, "1", w.Header().Get("Retry-After"))
	var payload map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &payload))
	assert.Equal(t, "Too Many Requests", payload["error"])
	assert.Equal(t, before+1, testutil.ToFloat64(metrics.APIRequestsRateLimitedTotal))

	// 250мс при RPS=2 дают 0.5 токена — всё ещё недостаточно.
	clock.Advance(250 * time.Millisecond)
	w = serveWithToken(h, "/api/v1/trending", addr, "")
	require.Equal(t, http.StatusTooManyRequests, w.Code)

	// Ещё 250мс доливают до 1 токена — запрос снова разрешён.
	clock.Advance(250 * time.Millisecond)
	w = serveWithToken(h, "/api/v1/trending", addr, "")
	require.Equal(t, http.StatusOK, w.Code)

	// Токен израсходован, следующий запрос снова отклоняется.
	w = serveWithToken(h, "/api/v1/trending", addr, "")
	require.Equal(t, http.StatusTooManyRequests, w.Code)

	// Долгий простой не накапливает больше burst.
	clock.Advance(time.Hour)
	for i := 0; i < 3; i++ {
		w = serveWithToken(h, "/api/v1/trending", addr, "")
		require.Equal(t, http.StatusOK, w.Code, "replenish #%d", i+1)
	}
	w = serveWithToken(h, "/api/v1/trending", addr, "")
	require.Equal(t, http.StatusTooManyRequests, w.Code)
}

func TestRateLimit_IndependentKeys(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	h := api.RateLimit(api.RateLimitConfig{RPS: 0.001, Burst: 1, Now: clock.Now})(okHandler())

	// Разные Bearer-токены имеют независимые ведра.
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", "192.0.2.1:1111", "token-a").Code)
	require.Equal(t, http.StatusTooManyRequests, serveWithToken(h, "/api/v1/trending", "192.0.2.1:1111", "token-a").Code)
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", "192.0.2.1:1111", "token-b").Code)
	require.Equal(t, http.StatusTooManyRequests, serveWithToken(h, "/api/v1/trending", "192.0.2.1:1111", "token-b").Code)

	// Токен ключуется отдельно от IP.
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", "192.0.2.1:9999", "token-c").Code)

	// Разные IP независимы, а разные порты одного IP делят ведро.
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", "192.0.2.20:1111", "").Code)
	require.Equal(t, http.StatusTooManyRequests, serveWithToken(h, "/api/v1/trending", "192.0.2.20:2222", "").Code)
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", "192.0.2.21:1111", "").Code)
	require.Equal(t, http.StatusTooManyRequests, serveWithToken(h, "/api/v1/trending", "192.0.2.21:2222", "").Code)
}

func TestRateLimit_BypassesNonAPIPaths(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	var received []string
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received = append(received, r.URL.Path)
		w.WriteHeader(http.StatusOK)
	})
	h := api.RateLimit(api.RateLimitConfig{RPS: 0.001, Burst: 1, Now: clock.Now})(next)
	const addr = "192.0.2.30:4321"

	paths := []string{"/health", "/ready", "/metrics", "/openapi.yaml"}
	for i := 0; i < 5; i++ {
		for _, path := range paths {
			w := serveWithToken(h, path, addr, "")
			require.Equal(t, http.StatusOK, w.Code, "%s #%d", path, i)
		}
	}
	assert.Len(t, received, 5*len(paths))

	// Служебные пути не израсходовали ведро для /api/v1/.
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", addr, "").Code)
	require.Equal(t, http.StatusTooManyRequests, serveWithToken(h, "/api/v1/trending", addr, "").Code)
}

func TestRateLimit_DisabledWhenRPSNonPositive(t *testing.T) {
	for _, rps := range []float64{0, -1} {
		t.Run("rps="+strconv.FormatFloat(rps, 'f', 0, 64), func(t *testing.T) {
			clock := newFakeClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
			h := api.RateLimit(api.RateLimitConfig{
				RPS:        rps,
				Burst:      1,
				MaxClients: 1,
				Now:        clock.Now,
			})(okHandler())
			for i := 0; i < 5; i++ {
				w := serveWithToken(h, "/api/v1/trending", "192.0.2.40:1234", "")
				require.Equal(t, http.StatusOK, w.Code, "запрос #%d при выключенном лимите", i+1)
			}
		})
	}
}

func TestRateLimit_InvalidBurstFallsBackToDefault(t *testing.T) {
	for _, burst := range []int{0, -1} {
		t.Run("burst="+strconv.Itoa(burst), func(t *testing.T) {
			clock := newFakeClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
			h := api.RateLimit(api.RateLimitConfig{
				RPS:   0.001,
				Burst: burst,
				Now:   clock.Now,
			})(okHandler())
			const addr = "192.0.2.50:1234"

			// Дефолтный burst равен 200.
			for i := 0; i < 200; i++ {
				w := serveWithToken(h, "/api/v1/trending", addr, "")
				require.Equal(t, http.StatusOK, w.Code, "запрос #%d", i+1)
			}
			w := serveWithToken(h, "/api/v1/trending", addr, "")
			require.Equal(t, http.StatusTooManyRequests, w.Code)
		})
	}
}

func TestRateLimit_InvalidMaxClientsFallsBackToDefault(t *testing.T) {
	for _, maxClients := range []int{0, -1} {
		t.Run("maxClients="+strconv.Itoa(maxClients), func(t *testing.T) {
			clock := newFakeClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
			h := api.RateLimit(api.RateLimitConfig{
				RPS:        0.001,
				Burst:      1,
				MaxClients: maxClients,
				Now:        clock.Now,
			})(okHandler())

			// Дефолтный лимит ключей равен 10000.
			for i := 0; i < 10000; i++ {
				w := serveWithToken(h, "/api/v1/trending", "192.168."+strconv.Itoa(i/256)+"."+strconv.Itoa(i%256)+":1", "")
				require.Equal(t, http.StatusOK, w.Code, "клиент #%d", i)
			}
			w := serveWithToken(h, "/api/v1/trending", "203.0.113.1:1", "")
			require.Equal(t, http.StatusTooManyRequests, w.Code)
			assert.Equal(t, "1", w.Header().Get("Retry-After"))
		})
	}
}

func TestRateLimit_MaxClientsBoundsAndEvictsIdle(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clock := newFakeClock(start)
	h := api.RateLimit(api.RateLimitConfig{
		RPS:        1,
		Burst:      1,
		MaxClients: 2,
		Now:        clock.Now,
	})(okHandler())
	const (
		addrA = "192.0.2.1:1"
		addrB = "192.0.2.2:1"
		addrC = "192.0.2.3:1"
		addrD = "192.0.2.4:1"
		addrE = "192.0.2.5:1"
		addrF = "192.0.2.6:1"
	)

	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", addrA, "").Code)
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", addrB, "").Code)
	w := serveWithToken(h, "/api/v1/trending", addrC, "")
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.Equal(t, "1", w.Header().Get("Retry-After"))

	// A обновляется через 2с и тем самым остаётся активным.
	clock.Advance(2 * time.Second)
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", addrA, "").Code)

	// К моменту t0+10m+1s B простаивает >10m, A — нет: B вытесняется, C допускается.
	clock.Advance(10*time.Minute + time.Second - 2*time.Second)
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", addrC, "").Code)

	// Место занято A и C; новый клиент E отклоняется (A не был вытеснен).
	require.Equal(t, http.StatusTooManyRequests, serveWithToken(h, "/api/v1/trending", addrE, "").Code)

	// Когда все клиенты простаивают >10m, новый клиент F вытесняет их и допускается.
	clock.Advance(11 * time.Minute)
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", addrF, "").Code)

	// После вытеснения A и C ведро A начинается заново — но снова занято F и A.
	// Проверяем, что A (вытесненный и созданный заново) допускается, а следующий новый — нет.
	require.Equal(t, http.StatusOK, serveWithToken(h, "/api/v1/trending", addrA, "").Code)
	require.Equal(t, http.StatusTooManyRequests, serveWithToken(h, "/api/v1/trending", addrD, "").Code)
}
