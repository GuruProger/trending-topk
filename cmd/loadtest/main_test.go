package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadConfig_Validate(t *testing.T) {
	valid := func() loadConfig {
		return loadConfig{
			url:          "http://localhost:8080/api/v1/trending",
			duration:     time.Second,
			concurrency:  1,
			timeout:      time.Second,
			maxErrorRate: 0.01,
		}
	}

	cfg := valid()
	require.NoError(t, cfg.validate())

	cases := []struct {
		name   string
		mutate func(*loadConfig)
	}{
		{"bad url", func(c *loadConfig) { c.url = "not-a-url" }},
		{"wrong scheme", func(c *loadConfig) { c.url = "ftp://localhost/x" }},
		{"zero duration", func(c *loadConfig) { c.duration = 0 }},
		{"zero concurrency", func(c *loadConfig) { c.concurrency = 0 }},
		{"negative rate", func(c *loadConfig) { c.rate = -1 }},
		{"zero timeout", func(c *loadConfig) { c.timeout = 0 }},
		{"max error rate too high", func(c *loadConfig) { c.maxErrorRate = 1.1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.mutate(&cfg)
			assert.Error(t, cfg.validate())
		})
	}
}

func TestPercentile(t *testing.T) {
	values := []time.Duration{10, 20, 30, 40, 50}

	assert.Equal(t, time.Duration(0), percentile(nil, 99))
	assert.Equal(t, time.Duration(10), percentile(values, 1))
	assert.Equal(t, time.Duration(30), percentile(values, 50))
	assert.Equal(t, time.Duration(50), percentile(values, 95))
	assert.Equal(t, time.Duration(50), percentile(values, 100))
}

func TestRunLoad_SuccessAgainstHTTPTestServer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"queries":[],"count":0}`))
	}))
	defer server.Close()

	cfg := loadConfig{
		url:          server.URL,
		duration:     120 * time.Millisecond,
		concurrency:  4,
		timeout:      time.Second,
		maxErrorRate: 0,
	}
	client := &http.Client{Timeout: cfg.timeout}

	res, err := runLoad(context.Background(), cfg, client)
	require.NoError(t, err)
	require.Greater(t, res.total, 0)
	assert.Zero(t, res.failed)
	assert.Equal(t, res.total, res.statuses[http.StatusOK])
	assert.GreaterOrEqual(t, res.elapsed, 100*time.Millisecond)

	var out bytes.Buffer
	printSummary(&out, res, cfg)
	assert.Contains(t, out.String(), "Результаты нагрузочного теста")
}

func TestRunLoad_CountsNon2xxAsErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	cfg := loadConfig{
		url:          server.URL,
		duration:     60 * time.Millisecond,
		concurrency:  2,
		timeout:      time.Second,
		maxErrorRate: 0,
	}

	res, err := runLoad(context.Background(), cfg, &http.Client{Timeout: cfg.timeout})
	require.NoError(t, err)
	require.Greater(t, res.total, 0)
	assert.Equal(t, res.total, res.failed)
	assert.Equal(t, res.total, res.statuses[http.StatusInternalServerError])
	assert.Equal(t, 1.0, res.errorRate())
}

func TestRunLoad_RespectsRateLimit(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := loadConfig{
		url:          server.URL,
		duration:     250 * time.Millisecond,
		concurrency:  10,
		rate:         40,
		timeout:      time.Second,
		maxErrorRate: 0,
	}

	res, err := runLoad(context.Background(), cfg, &http.Client{Timeout: cfg.timeout})
	require.NoError(t, err)
	assert.Greater(t, res.total, 0)
	assert.Less(t, res.total, 20, "при лимите 40 RPS за 250ms должно быть около 10 запросов")
}
