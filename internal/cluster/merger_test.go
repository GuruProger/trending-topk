package cluster

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/metrics"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/storage"
)

func newLocalStore(t *testing.T, events map[string]int) storage.TrendingStorage {
	t.Helper()
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	now := time.Now().UnixMilli()
	user := 0
	for query, count := range events {
		for i := 0; i < count; i++ {
			user++
			store.Add(models.SearchEvent{
				Query:     query,
				Timestamp: now,
				UserID:    "cluster-user-" + query + "-" + time.Duration(user).String(),
			})
		}
	}
	return store
}

func topServer(t *testing.T, entries []storage.QueryCount, wantLimit string, wantToken string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/internal/top", r.URL.Path)
		if wantLimit != "" {
			assert.Equal(t, wantLimit, r.URL.Query().Get("limit"))
		}
		if wantToken != "" {
			assert.Equal(t, "Bearer "+wantToken, r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"queries": entries,
			"count":   len(entries),
		}))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestMerger_MergesLocalAndPeers(t *testing.T) {
	local := newLocalStore(t, map[string]int{"iphone": 2, "samsung": 1})
	peer1 := topServer(t, []storage.QueryCount{
		{Query: "iphone", Count: 3},
		{Query: "pixel", Count: 2},
	}, "", "secret")
	peer2 := topServer(t, []storage.QueryCount{
		{Query: "iphone", Count: 1},
		{Query: "pixel", Count: 1},
		{Query: "alpha", Count: 4},
	}, "", "secret")

	merger := NewMerger(local, Options{
		Peers:   []string{peer1.URL + "/", peer2.URL},
		Timeout: time.Second,
		Token:   "secret",
	})
	assert.Equal(t, 2, merger.PeerCount())

	entries, partial := merger.GetTopEntries(context.Background(), 3)
	require.False(t, partial)
	assert.Equal(t, []storage.QueryCount{
		{Query: "iphone", Count: 6},
		{Query: "alpha", Count: 4},
		{Query: "pixel", Count: 3},
	}, entries)

	names, partial := merger.GetTop(context.Background(), 2)
	require.False(t, partial)
	assert.Equal(t, []string{"iphone", "alpha"}, names)
}

func TestMerger_PropagatesLimitToPeers(t *testing.T) {
	var gotLimit string
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotLimit = r.URL.Query().Get("limit")
		_, _ = w.Write([]byte(`{"queries":[],"count":0}`))
	}))
	t.Cleanup(peer.Close)

	merger := NewMerger(newLocalStore(t, map[string]int{"a": 1}), Options{Peers: []string{peer.URL}, Timeout: time.Second})
	_, partial := merger.GetTopEntries(context.Background(), 7)
	require.False(t, partial)
	assert.Equal(t, "7", gotLimit)
}

func TestMerger_PartialOnPeerHTTPError(t *testing.T) {
	local := newLocalStore(t, map[string]int{"nokia": 1})
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(bad.Close)
	good := topServer(t, []storage.QueryCount{{Query: "alpha", Count: 3}}, "10", "")

	before := testutil.ToFloat64(metrics.MergePartialResultsTotal)
	errBefore := testutil.ToFloat64(metrics.MergeRequestsTotal.WithLabelValues(bad.URL, "error"))
	merger := NewMerger(local, Options{Peers: []string{bad.URL, good.URL}, Timeout: time.Second})

	entries, partial := merger.GetTopEntries(context.Background(), 10)
	require.True(t, partial)
	assert.Equal(t, []storage.QueryCount{
		{Query: "alpha", Count: 3},
		{Query: "nokia", Count: 1},
	}, entries)
	assert.Equal(t, before+1, testutil.ToFloat64(metrics.MergePartialResultsTotal))
	assert.Equal(t, errBefore+1, testutil.ToFloat64(metrics.MergeRequestsTotal.WithLabelValues(bad.URL, "error")))
	assert.Equal(t, float64(0), testutil.ToFloat64(metrics.MergePeerUp.WithLabelValues(bad.URL)))
	assert.Equal(t, float64(1), testutil.ToFloat64(metrics.MergePeerUp.WithLabelValues(good.URL)))
}

func TestMerger_CanceledRequestDoesNotMarkPeerDown(t *testing.T) {
	local := newLocalStore(t, map[string]int{"local": 1})
	peer := "http://127.0.0.1:0"
	beforePartial := testutil.ToFloat64(metrics.MergePartialResultsTotal)
	beforeErr := testutil.ToFloat64(metrics.MergeRequestsTotal.WithLabelValues(peer, "error"))

	merger := NewMerger(local, Options{Peers: []string{peer}, Timeout: time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	entries, partial := merger.GetTopEntries(ctx, 10)
	assert.False(t, partial)
	assert.Equal(t, []storage.QueryCount{{Query: "local", Count: 1}}, entries)
	assert.Equal(t, beforePartial, testutil.ToFloat64(metrics.MergePartialResultsTotal))
	assert.Equal(t, beforeErr, testutil.ToFloat64(metrics.MergeRequestsTotal.WithLabelValues(peer, "error")))
	assert.Equal(t, float64(0), testutil.ToFloat64(metrics.MergePeerUp.WithLabelValues(peer)))
}

func TestMerger_PartialOnTimeoutAndInvalidJSON(t *testing.T) {
	local := newLocalStore(t, map[string]int{"local": 2})

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(500 * time.Millisecond):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(slow.Close)
	invalid := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("{broken"))
	}))
	t.Cleanup(invalid.Close)
	negative := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"queries": []map[string]any{{"query": "x", "count": -1}},
			"count":   1,
		})
	}))
	t.Cleanup(negative.Close)

	merger := NewMerger(local, Options{
		Peers:   []string{slow.URL, invalid.URL, negative.URL},
		Timeout: 50 * time.Millisecond,
	})
	start := time.Now()
	entries, partial := merger.GetTopEntries(context.Background(), 10)
	assert.Less(t, time.Since(start), 400*time.Millisecond)
	require.True(t, partial)
	assert.Equal(t, []storage.QueryCount{{Query: "local", Count: 2}}, entries)
}

func TestMerger_NoPeersAndEmptyLimit(t *testing.T) {
	local := newLocalStore(t, map[string]int{"iphone": 2, "pixel": 1})
	merger := NewMerger(local, Options{})

	entries, partial := merger.GetTopEntries(context.Background(), 10)
	require.False(t, partial)
	assert.Equal(t, []storage.QueryCount{{Query: "iphone", Count: 2}, {Query: "pixel", Count: 1}}, entries)

	empty, partial := merger.GetTopEntries(context.Background(), 0)
	require.False(t, partial)
	assert.Empty(t, empty)
}

func TestMerger_FiltersZeroCountsEntries(t *testing.T) {
	local := newLocalStore(t, map[string]int{})
	peer := topServer(t, []storage.QueryCount{{Query: "zero", Count: 0}, {Query: "ok", Count: 1}}, "10", "")
	merger := NewMerger(local, Options{Peers: []string{peer.URL}, Timeout: time.Second})

	entries, partial := merger.GetTopEntries(context.Background(), 10)
	require.False(t, partial)
	assert.Equal(t, []storage.QueryCount{{Query: "ok", Count: 1}}, entries)
}

func TestMerger_InvalidPeerURLRequestError(t *testing.T) {
	merger := NewMerger(newLocalStore(t, map[string]int{"a": 1}), Options{
		Peers:   []string{"http://[::1"},
		Timeout: time.Second,
	})
	entries, partial := merger.GetTopEntries(context.Background(), 10)
	require.True(t, partial)
	assert.Equal(t, []storage.QueryCount{{Query: "a", Count: 1}}, entries)
}

func TestMerger_RequestCreationError(t *testing.T) {
	merger := NewMerger(newLocalStore(t, map[string]int{}), Options{})
	_, err := merger.fetchPeer(context.Background(), "://bad", 10)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "создание запроса")
}
