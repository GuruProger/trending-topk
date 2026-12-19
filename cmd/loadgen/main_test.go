package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/models"
)

var errBrokerUnavailable = errors.New("broker unavailable")

type fakeBatchWriter struct {
	mu       sync.Mutex
	messages []kafka.Message
	failOn   int
	calls    int
}

func (w *fakeBatchWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	if w.failOn > 0 && w.calls == w.failOn {
		return errBrokerUnavailable
	}
	w.messages = append(w.messages, msgs...)
	return nil
}

func (w *fakeBatchWriter) snapshot() []kafka.Message {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]kafka.Message(nil), w.messages...)
}

func TestGenConfig_Validate(t *testing.T) {
	base := genConfig{
		brokers:       []string{"localhost:9092"},
		topic:         "search_events",
		duration:      time.Second,
		rate:          100,
		duplicateRate: 0.1,
		poisonRate:    0.05,
		queries:       10,
		users:         5,
		batchSize:     10,
		batchTimeout:  50 * time.Millisecond,
	}
	require.NoError(t, base.validate())

	tests := []struct {
		name string
		mod  func(*genConfig)
	}{
		{"no brokers", func(c *genConfig) { c.brokers = nil }},
		{"empty broker", func(c *genConfig) { c.brokers = []string{" "} }},
		{"empty topic", func(c *genConfig) { c.topic = " " }},
		{"zero duration", func(c *genConfig) { c.duration = 0 }},
		{"zero rate", func(c *genConfig) { c.rate = 0 }},
		{"negative duplicate rate", func(c *genConfig) { c.duplicateRate = -0.1 }},
		{"duplicate rate > 1", func(c *genConfig) { c.duplicateRate = 1.1 }},
		{"poison rate > 1", func(c *genConfig) { c.poisonRate = 2 }},
		{"negative hot share", func(c *genConfig) { c.hotShare = -0.1 }},
		{"hot share > 1", func(c *genConfig) { c.hotShare = 1.1 }},
		{"hot query without share", func(c *genConfig) { c.hotQuery = "hot" }},
		{"whitespace hot query without share", func(c *genConfig) { c.hotQuery = "   " }},
		{"hot share without query", func(c *genConfig) { c.hotShare = 0.5 }},
		{"whitespace hot query with share", func(c *genConfig) { c.hotQuery = " \t "; c.hotShare = 0.5 }},
		{"zero queries", func(c *genConfig) { c.queries = 0 }},
		{"zero users", func(c *genConfig) { c.users = 0 }},
		{"zero batch size", func(c *genConfig) { c.batchSize = 0 }},
		{"zero batch timeout", func(c *genConfig) { c.batchTimeout = 0 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := base
			tt.mod(&cfg)
			require.Error(t, cfg.validate())
		})
	}
}

func TestRun_NilWriter(t *testing.T) {
	cfg := genConfig{
		brokers: []string{"localhost:9092"}, topic: "t", duration: time.Second, rate: 10,
		queries: 1, users: 1, batchSize: 1, batchTimeout: time.Millisecond,
	}
	_, err := run(context.Background(), cfg, nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "writer")
}

func TestRun_GeneratesValidDuplicatesAndPoison(t *testing.T) {
	cfg := genConfig{
		brokers:       []string{"localhost:9092"},
		topic:         "search_events",
		duration:      250 * time.Millisecond,
		rate:          400,
		duplicateRate: 0.5,
		poisonRate:    0.25,
		queries:       8,
		users:         4,
		batchSize:     16,
		batchTimeout:  25 * time.Millisecond,
		seed:          1234,
	}
	writer := &fakeBatchWriter{}
	var out bytes.Buffer

	stats, err := run(context.Background(), cfg, writer, &out)
	require.NoError(t, err)

	assert.Positive(t, stats.generated)
	assert.Positive(t, stats.poison, "при poison-rate=0.25 ожидаются poison-сообщения")
	assert.Positive(t, stats.valid)
	assert.Positive(t, stats.duplicates, "при duplicate-rate=0.5 ожидаются дубли")
	assert.Zero(t, stats.errors)
	assert.Equal(t, stats.valid+stats.duplicates+stats.poison, stats.sent)
	assert.Contains(t, out.String(), "loadgen: duration=")
	assert.Contains(t, out.String(), "errors=0")

	messages := writer.snapshot()
	require.Len(t, messages, int(stats.sent))

	eventIDs := make(map[string]int)
	var duplicates, poison int
	for _, msg := range messages {
		if string(msg.Key) == "poison" {
			poison++
			var event models.SearchEvent
			if err := json.Unmarshal(msg.Value, &event); err == nil {
				assert.Empty(t, event.Query, "валидный JSON poison-сообщения должен иметь пустой query")
			}
			continue
		}

		var event models.SearchEvent
		require.NoError(t, json.Unmarshal(msg.Value, &event))
		assert.Equal(t, string(msg.Key), event.Query, "ключ сообщения обязан совпадать с query для hash-партиционирования")
		assert.NotEmpty(t, event.EventID)
		assert.Positive(t, event.Timestamp)
		if strings.HasPrefix(event.UserID, "loadu-") {
			eventIDs[event.EventID]++
		}
	}
	assert.Equal(t, int(stats.poison), poison)
	for id, count := range eventIDs {
		assert.LessOrEqual(t, count, 2, "event_id %s не должен встречаться больше двух раз", id)
		if count == 2 {
			duplicates++
		}
	}
	assert.Equal(t, int(stats.duplicates), duplicates, "каждый дубль — вторая копия того же event_id")
}

func TestRun_WriterErrorReturnsError(t *testing.T) {
	cfg := genConfig{
		brokers:       []string{"localhost:9092"},
		topic:         "search_events",
		duration:      300 * time.Millisecond,
		rate:          1000,
		duplicateRate: 0,
		poisonRate:    0,
		queries:       5,
		users:         5,
		batchSize:     4,
		batchTimeout:  5 * time.Millisecond,
		seed:          1,
	}
	writer := &fakeBatchWriter{failOn: 1}
	stats, err := run(context.Background(), cfg, writer, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, errBrokerUnavailable, "ошибка writer'а должна оборачиваться")
	assert.Equal(t, int64(1), stats.errors)
	assert.Zero(t, stats.sent)
	assert.Empty(t, writer.snapshot())
}

func TestRun_ContextCanceled(t *testing.T) {
	cfg := genConfig{
		brokers: []string{"localhost:9092"}, topic: "search_events", duration: 5 * time.Second, rate: 100,
		queries: 2, users: 2, batchSize: 5, batchTimeout: 5 * time.Millisecond, seed: 1,
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	stats, err := run(ctx, cfg, &fakeBatchWriter{}, nil)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.NotZero(t, stats.elapsed)
}

func TestParseConfig_DefaultsAndFlags(t *testing.T) {
	env := map[string]string{"KAFKA_BROKERS": " k1:9092, k2:9092 ", "KAFKA_TOPIC": "custom"}
	cfg, err := parseConfig(nil, func(k string) string { return env[k] }, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, []string{"k1:9092", "k2:9092"}, cfg.brokers)
	assert.Equal(t, "custom", cfg.topic)
	assert.Equal(t, 10*time.Second, cfg.duration)
	assert.Equal(t, 500, cfg.rate)
	assert.Equal(t, 0.05, cfg.duplicateRate)
	assert.Equal(t, 0.01, cfg.poisonRate)
	assert.Empty(t, cfg.hotQuery)
	assert.Zero(t, cfg.hotShare)

	cfg, err = parseConfig([]string{
		"-brokers", "b1:9092,b2:9092", "-topic", "t", "-duration", "2s", "-rate", "50",
		"-duplicate-rate", "0.2", "-poison-rate", "0", "-hot-query", "hot query with spaces",
		"-hot-share", "0.35", "-queries", "7", "-users", "3",
		"-batch-size", "9", "-batch-timeout", "30ms", "-seed", "42",
	}, func(string) string { return "" }, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, []string{"b1:9092", "b2:9092"}, cfg.brokers)
	assert.Equal(t, 2*time.Second, cfg.duration)
	assert.Equal(t, 50, cfg.rate)
	assert.Equal(t, 0.2, cfg.duplicateRate)
	assert.Zero(t, cfg.poisonRate)
	assert.Equal(t, "hot query with spaces", cfg.hotQuery)
	assert.Equal(t, 0.35, cfg.hotShare)
	assert.Equal(t, 7, cfg.queries)
	assert.Equal(t, 3, cfg.users)
	assert.Equal(t, 9, cfg.batchSize)
	assert.Equal(t, 30*time.Millisecond, cfg.batchTimeout)
	assert.Equal(t, int64(42), cfg.seed)
}

func TestParseConfig_Help(t *testing.T) {
	var out bytes.Buffer
	_, err := parseConfig([]string{"-h"}, func(string) string { return "" }, &out)
	require.ErrorIs(t, err, flag.ErrHelp)
	assert.Contains(t, out.String(), "Usage of loadgen")
	assert.Contains(t, out.String(), "-poison-rate")
}

func TestParseConfig_Errors(t *testing.T) {
	_, err := parseConfig([]string{"-unknown"}, func(string) string { return "" }, io.Discard)
	require.Error(t, err)

	_, err = parseConfig([]string{"-rate", "0"}, func(string) string { return "" }, io.Discard)
	require.Error(t, err)

	_, err = parseConfig([]string{"-brokers", " , "}, func(string) string { return "" }, io.Discard)
	require.Error(t, err)
}

func TestParseConfig_HotQueryValidation(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr bool
	}{
		{"defaults", nil, false},
		{"hot query and share", []string{"-hot-query", "купить ноутбук", "-hot-share", "0.25"}, false},
		{"hot query share one", []string{"-hot-query", " hot ", "-hot-share", "1"}, false},
		{"hot query without share", []string{"-hot-query", "hot"}, true},
		{"hot query empty explicit", []string{"-hot-query", "", "-hot-share", "0.1"}, true},
		{"hot query whitespace with share", []string{"-hot-query", "   ", "-hot-share", "0.1"}, true},
		{"hot query whitespace without share", []string{"-hot-query", " \t "}, true},
		{"hot share without query", []string{"-hot-share", "0.5"}, true},
		{"negative hot share", []string{"-hot-query", "hot", "-hot-share", "-0.1"}, true},
		{"hot share above one", []string{"-hot-query", "hot", "-hot-share", "1.1"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := parseConfig(tt.args, func(string) string { return "" }, io.Discard)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if len(tt.args) > 0 {
				assert.NotEmpty(t, cfg.hotQuery)
			}
		})
	}

	cfg, err := parseConfig([]string{"-hot-query", "  query with spaces  ", "-hot-share", "0.4"}, func(string) string { return "" }, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, "  query with spaces  ", cfg.hotQuery, "hot-query сохраняется как передан")
	assert.Equal(t, 0.4, cfg.hotShare)
}

func TestPickQuery_HotShareDistribution(t *testing.T) {
	cfg := genConfig{queries: 7, hotQuery: "горячий запрос", hotShare: 0.3}
	rng := rand.New(rand.NewSource(42))
	const total = 10000
	hot, regular := 0, 0
	for i := 0; i < total; i++ {
		query := pickQuery(rng, cfg)
		if query == cfg.hotQuery {
			hot++
			continue
		}
		regular++
		require.True(t, strings.HasPrefix(query, "loadq-"), "неожиданный query %q", query)
		n, err := strconv.Atoi(strings.TrimPrefix(query, "loadq-"))
		require.NoError(t, err)
		assert.GreaterOrEqual(t, n, 0)
		assert.Less(t, n, cfg.queries)
	}
	assert.Positive(t, hot)
	assert.Positive(t, regular)
	assert.InDelta(t, 0.3, float64(hot)/float64(total), 0.03)

	rngZero := rand.New(rand.NewSource(42))
	for i := 0; i < 200; i++ {
		query := pickQuery(rngZero, genConfig{queries: 5})
		assert.True(t, strings.HasPrefix(query, "loadq-"))
	}

	rngOne := rand.New(rand.NewSource(42))
	for i := 0; i < 200; i++ {
		query := pickQuery(rngOne, genConfig{queries: 5, hotQuery: "hot", hotShare: 1})
		assert.Equal(t, "hot", query)
	}
}

func TestRun_HotQueryMixAndDuplicates(t *testing.T) {
	cfg := genConfig{
		brokers:       []string{"localhost:9092"},
		topic:         "search_events",
		duration:      400 * time.Millisecond,
		rate:          300,
		duplicateRate: 0.4,
		poisonRate:    0,
		hotQuery:      "горячий запрос",
		hotShare:      0.35,
		queries:       8,
		users:         4,
		batchSize:     16,
		batchTimeout:  25 * time.Millisecond,
		seed:          2026,
	}
	writer := &fakeBatchWriter{}
	var out bytes.Buffer

	stats, err := run(context.Background(), cfg, writer, &out)
	require.NoError(t, err)
	assert.Zero(t, stats.poison)
	assert.Positive(t, stats.valid)
	assert.Positive(t, stats.duplicates)
	assert.Zero(t, stats.errors)

	messages := writer.snapshot()
	require.Len(t, messages, int(stats.sent))

	hotCount, regularCount := 0, 0
	seen := make(map[string][]kafka.Message)
	for _, msg := range messages {
		var event models.SearchEvent
		require.NoError(t, json.Unmarshal(msg.Value, &event))
		assert.Equal(t, string(msg.Key), event.Query, "ключ сообщения обязан совпадать с query")
		if event.Query == cfg.hotQuery {
			hotCount++
		} else {
			regularCount++
			assert.True(t, strings.HasPrefix(event.Query, "loadq-"), "неожиданный query %q", event.Query)
		}
		seen[event.EventID] = append(seen[event.EventID], msg)
	}
	assert.Positive(t, hotCount, "ожидаются события с hot-query")
	assert.Positive(t, regularCount, "ожидаются обычные loadq-* события")

	duplicates := 0
	for id, copies := range seen {
		assert.LessOrEqual(t, len(copies), 2, "event_id %s встречается %d раз", id, len(copies))
		if len(copies) == 2 {
			duplicates++
			assert.Equal(t, copies[0].Value, copies[1].Value, "дубль должен иметь тот же payload")
			assert.Equal(t, copies[0].Key, copies[1].Key, "дубль должен иметь тот же key")
		}
	}
	assert.Equal(t, int(stats.duplicates), duplicates, "каждый дубль — вторая копия того же event_id")
}

func TestBuildWriter_UsesHashBalancerOnQueryKey(t *testing.T) {
	cfg := genConfig{
		brokers: []string{"k1:9092", "k2:9092"}, topic: "search_events",
		batchSize: 25, batchTimeout: 75 * time.Millisecond,
	}
	w := buildWriter(cfg)
	assert.Equal(t, "search_events", w.Topic)
	assert.IsType(t, &kafka.Hash{}, w.Balancer)
	assert.Equal(t, 25, w.BatchSize)
	assert.Equal(t, 75*time.Millisecond, w.BatchTimeout)
	assert.Equal(t, kafka.RequireAll, w.RequiredAcks)
	assert.False(t, w.Async)
}

func TestSplitBrokers(t *testing.T) {
	assert.Equal(t, []string{"a:9092", "b:9092"}, splitBrokers(" a:9092 , , b:9092 "))
	assert.Empty(t, splitBrokers("  , "))
}

func TestFormatSummary(t *testing.T) {
	s := runStats{generated: 10, valid: 8, duplicates: 2, poison: 2, sent: 12, elapsed: 2 * time.Second}
	got := formatSummary(s)
	assert.Contains(t, got, "duration=2s")
	assert.Contains(t, got, "generated=10")
	assert.Contains(t, got, "sent=12")
	assert.Contains(t, got, "rate=6.0 msg/s")
}
