package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/api"
	"github.com/GuruProger/trending-topk/internal/storage"
)

func newReadinessRouter(opts ...api.Option) chi.Router {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	h := api.NewHandler(store, opts...)
	r := chi.NewRouter()
	h.RegisterRoutes(r)
	return r
}

func TestReady_NoCheckReturnsOK(t *testing.T) {
	r := newReadinessRouter()

	w := serve(r, http.MethodGet, "/ready", "")

	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "OK", w.Body.String())
}

func TestReady_CheckSuccessReturnsOK(t *testing.T) {
	called := false
	r := newReadinessRouter(api.WithReadinessCheck(func(context.Context) error {
		called = true
		return nil
	}))

	w := serve(r, http.MethodGet, "/ready", "")

	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "OK", w.Body.String())
	assert.True(t, called)
}

func TestReady_CheckFailureReturns503JSON(t *testing.T) {
	sentinel := errors.New("redis недоступен")
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	h := api.NewHandler(store, api.WithReadinessCheck(func(context.Context) error {
		return sentinel
	}))
	r := chi.NewRouter()
	r.Use(api.RequestID)
	h.RegisterRoutes(r)

	req := httptest.NewRequest(http.MethodGet, "/ready", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	requestID := w.Header().Get("X-Request-ID")
	require.NotEmpty(t, requestID)

	var payload map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &payload))
	assert.Equal(t, "Not ready", payload["error"])
	assert.Equal(t, requestID, payload["request_id"])
}

func TestReady_CheckReceivesDeadlineAndRequestCancellation(t *testing.T) {
	t.Run("deadline", func(t *testing.T) {
		var (
			gotDeadline time.Time
			hasDeadline bool
		)
		r := newReadinessRouter(api.WithReadinessCheck(func(ctx context.Context) error {
			gotDeadline, hasDeadline = ctx.Deadline()
			return nil
		}))

		start := time.Now()
		w := serve(r, http.MethodGet, "/ready", "")
		require.Equal(t, http.StatusOK, w.Code)
		require.True(t, hasDeadline, "readiness check должен получать контекст с дедлайном")
		assert.WithinDuration(t, start.Add(2*time.Second), gotDeadline, 500*time.Millisecond)
	})

	t.Run("parent cancellation propagates", func(t *testing.T) {
		reqCtx, cancelReq := context.WithCancel(context.Background())
		defer cancelReq()

		var (
			gotErr      error
			hasDeadline bool
		)
		r := newReadinessRouter(api.WithReadinessCheck(func(ctx context.Context) error {
			_, hasDeadline = ctx.Deadline()
			cancelReq()
			<-ctx.Done()
			gotErr = ctx.Err()
			return gotErr
		}))

		req := httptest.NewRequest(http.MethodGet, "/ready", nil).WithContext(reqCtx)
		w := httptest.NewRecorder()
		start := time.Now()
		r.ServeHTTP(w, req)

		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.True(t, hasDeadline)
		assert.ErrorIs(t, gotErr, context.Canceled)
		assert.Less(t, time.Since(start), time.Second, "отмена родительского контекста должна прерывать проверку сразу, а не по 2с таймауту")
	})
}
