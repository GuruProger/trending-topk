package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/config"
	"github.com/GuruProger/trending-topk/internal/storage"
)

// startRunWithInternalListener запускает run() с двумя реальными loopback-слушателями
// и возвращает адреса публичного и internal-серверов.
func startRunWithInternalListener(t *testing.T, cfg *config.Config, deps appDeps) (string, string, context.CancelFunc, <-chan error) {
	t.Helper()

	addrCh := make(chan string, 2)
	deps.listen = func(network, address string) (net.Listener, error) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		addrCh <- ln.Addr().String()
		return ln, nil
	}
	if deps.logger == nil {
		deps.logger = discardLogger()
	}

	ctx, cancel := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- run(ctx, cfg, deps)
	}()
	t.Cleanup(cancel)

	nextAddr := func() string {
		select {
		case addr := <-addrCh:
			return addr
		case err := <-runErrCh:
			t.Fatalf("run завершился до открытия слушателей: %v", err)
			return ""
		case <-time.After(3 * time.Second):
			t.Fatal("слушатель не открылся за 3с")
			return ""
		}
	}
	publicAddr := nextAddr()
	internalAddr := nextAddr()
	return publicAddr, internalAddr, cancel, runErrCh
}

func TestRun_InternalListenerIsolation(t *testing.T) {
	cases := []struct {
		name         string
		token        string
		unauthorized bool
	}{
		{name: "with token", token: "internal-secret", unauthorized: true},
		{name: "without token", token: "", unauthorized: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(t)
			cfg.Server.InternalPort = "8081"
			cfg.Server.InternalToken = tc.token
			fc := newFakeConsumer(nil)

			publicAddr, internalAddr, cancel, errCh := startRunWithInternalListener(t, cfg, appDeps{
				logger:      discardLogger(),
				newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner { return fc },
			})
			waitHealth(t, publicAddr)
			waitHealth(t, internalAddr)

			publicBase := "http://" + publicAddr
			internalBase := "http://" + internalAddr

			// Публичный порт не обслуживает /internal/top, даже с корректным токеном.
			resp, _ := doHTTP(t, http.MethodGet, publicBase+"/internal/top", "", "", nil)
			require.Equal(t, http.StatusNotFound, resp.StatusCode)
			if tc.token != "" {
				resp, _ = doHTTP(t, http.MethodGet, publicBase+"/internal/top", "", "Bearer "+tc.token, nil)
				require.Equal(t, http.StatusNotFound, resp.StatusCode)
			}

			// Публичный API доступен на публичном порту и отсутствует на internal.
			resp, _ = doHTTP(t, http.MethodGet, publicBase+"/api/v1/trending?limit=1", "", "", nil)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			resp, _ = doHTTP(t, http.MethodGet, internalBase+"/api/v1/trending?limit=1", "", "", nil)
			require.Equal(t, http.StatusNotFound, resp.StatusCode)

			// /health работает на обоих портах.
			resp, _ = doHTTP(t, http.MethodGet, publicBase+"/health", "", "", nil)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			resp, _ = doHTTP(t, http.MethodGet, internalBase+"/health", "", "", nil)
			require.Equal(t, http.StatusOK, resp.StatusCode)

			// /internal/top на internal: 401 без токена (если токен задан), 200 с токеном.
			if tc.unauthorized {
				resp, _ = doHTTP(t, http.MethodGet, internalBase+"/internal/top", "", "", nil)
				require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
			}
			auth := ""
			if tc.token != "" {
				auth = "Bearer " + tc.token
			}
			resp, body := doHTTP(t, http.MethodGet, internalBase+"/internal/top?limit=5", "", auth, nil)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			var payload struct {
				Queries []storage.QueryCount `json:"queries"`
				Count   int                  `json:"count"`
			}
			require.NoError(t, json.Unmarshal([]byte(body), &payload))
			assert.Zero(t, payload.Count)

			cancel()
			require.NoError(t, waitRunResult(t, errCh))
			assert.Equal(t, int32(1), fc.stopCalls.Load())
		})
	}
}

func TestRun_RateLimitWiring(t *testing.T) {
	cfg := testConfig(t)
	cfg.Server.RateLimitRPS = 0.001
	cfg.Server.RateLimitBurst = 1
	cfg.Server.RateLimitMaxClients = 100
	fc := newFakeConsumer(nil)

	addr, cancel, errCh := startRunWithListener(t, cfg, appDeps{
		logger:      discardLogger(),
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner { return fc },
	})
	waitHealth(t, addr)
	base := "http://" + addr

	resp, _ := doHTTP(t, http.MethodGet, base+"/api/v1/trending?limit=1", "", "", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	resp, body := doHTTP(t, http.MethodGet, base+"/api/v1/trending?limit=1", "", "", nil)
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	assert.Contains(t, resp.Header.Get("Content-Type"), "application/json")
	assert.Contains(t, body, "Too Many Requests")
	retryAfter, err := strconv.Atoi(resp.Header.Get("Retry-After"))
	require.NoError(t, err, "Retry-After должен быть целым числом секунд")
	assert.Greater(t, retryAfter, 0)

	// Служебные эндпоинты не лимитируются.
	for _, path := range []string{"/health", "/ready"} {
		resp, _ = doHTTP(t, http.MethodGet, base+path, "", "", nil)
		require.Equal(t, http.StatusOK, resp.StatusCode, path)
	}

	cancel()
	require.NoError(t, waitRunResult(t, errCh))
	assert.Equal(t, int32(1), fc.stopCalls.Load())
}

func waitHTTPSHealth(t *testing.T, client *http.Client, url string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			lastErr = errors.New(resp.Status)
		} else {
			lastErr = err
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("TLS internal-сервер не стал доступен по %s: %v", url, lastErr)
}

func TestRun_InternalListenerTLS(t *testing.T) {
	pki := generateTestPKI(t)
	cfg := testConfig(t)
	cfg.Server.InternalPort = "8081"
	cfg.Server.InternalToken = "internal-secret"
	cfg.Server.InternalTLSCertFile = pki.serverCertFile
	cfg.Server.InternalTLSKeyFile = pki.serverKeyFile
	cfg.Server.InternalTLSClientCA = pki.caFile
	fc := newFakeConsumer(nil)

	publicAddr, internalAddr, cancel, errCh := startRunWithInternalListener(t, cfg, appDeps{
		logger:      discardLogger(),
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner { return fc },
	})
	waitHealth(t, publicAddr)

	tlsClient, err := buildPeerHTTPClient(pki.clientCertFile, pki.clientKeyFile, pki.caFile, 2*time.Second)
	require.NoError(t, err)
	t.Cleanup(tlsClient.CloseIdleConnections)
	internalBase := "https://" + internalAddr
	waitHTTPSHealth(t, tlsClient, internalBase+"/health")

	req, err := http.NewRequest(http.MethodGet, internalBase+"/internal/top", nil)
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer internal-secret")
	resp, err := tlsClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	// Без клиентского сертификата mTLS-сервер отклоняет соединение.
	noCertClient, err := buildPeerHTTPClient("", "", pki.caFile, 2*time.Second)
	require.NoError(t, err)
	t.Cleanup(noCertClient.CloseIdleConnections)
	respNoCert, err := noCertClient.Get(internalBase + "/health")
	if err == nil {
		_ = respNoCert.Body.Close()
		t.Fatal("ожидалась ошибка mTLS без клиентского сертификата")
	}

	// Публичный порт остаётся HTTP и не отдаёт /internal/top.
	respPublic, _ := doHTTP(t, http.MethodGet, "http://"+publicAddr+"/internal/top", "", "", nil)
	require.Equal(t, http.StatusNotFound, respPublic.StatusCode)
	respPublic, _ = doHTTP(t, http.MethodGet, "http://"+publicAddr+"/health", "", "", nil)
	require.Equal(t, http.StatusOK, respPublic.StatusCode)

	cancel()
	require.NoError(t, waitRunResult(t, errCh))
	assert.Equal(t, int32(1), fc.stopCalls.Load())
}
