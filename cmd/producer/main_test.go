package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/models"
)

func TestDemoBatchesStructure(t *testing.T) {
	batches := demoBatches()
	require.Len(t, batches, 2)

	wantEvents := [][]int{{5, 4, 3}, {2, 1}}
	for i, batch := range batches {
		require.Len(t, batch.scenarios, len(wantEvents[i]), "батч %d", i+1)
		for j, s := range batch.scenarios {
			assert.Len(t, s.queries, wantEvents[i][j], "батч %d, сценарий %d", i+1, j+1)
			assert.Equal(t, len(s.queries), s.wantAccepted+s.wantBlocked,
				"ожидания должны покрывать все события сценария %d", j+1)
		}
	}

	assert.Len(t, batches[0].events(), 12, "батч 1")
	assert.Len(t, batches[1].events(), 3, "батч 2")
}

func TestDemoBatchesExpectedTotals(t *testing.T) {
	var messages, accepted, blocked int
	for _, batch := range demoBatches() {
		messages += len(batch.events())
		a, b := batch.expected()
		accepted += a
		blocked += b
	}

	assert.Equal(t, 15, messages, "всего сообщений за демо")
	assert.Equal(t, 9, accepted, "ожидаемых accepted")
	assert.Equal(t, 6, blocked, "ожидаемых blocked_antibot")
}

func TestDemoScenariosMatchAntiBotExpectations(t *testing.T) {
	var scenarios []scenario
	for _, batch := range demoBatches() {
		scenarios = append(scenarios, batch.scenarios...)
	}
	require.Len(t, scenarios, 5)

	want := []struct {
		userID        string
		events        int
		uniqueQueries int
		accepted      int
		blocked       int
	}{
		{userID: "bot-user-456", events: 5, uniqueQueries: 1, accepted: 3, blocked: 2},
		{userID: "legit-user-789", events: 4, uniqueQueries: 4, accepted: 4, blocked: 0},
		{userID: "bot-user-456", events: 3, uniqueQueries: 1, accepted: 0, blocked: 3},
		{userID: "bot-user-456", events: 2, uniqueQueries: 1, accepted: 1, blocked: 1},
		{userID: "another-bot-999", events: 1, uniqueQueries: 1, accepted: 1, blocked: 0},
	}

	for i, w := range want {
		s := scenarios[i]
		assert.Equal(t, w.userID, s.userID, "сценарий %d", i+1)
		assert.Len(t, s.queries, w.events, "сценарий %d", i+1)
		assert.Len(t, uniqueValues(s.queries), w.uniqueQueries, "сценарий %d", i+1)
		assert.Equal(t, w.accepted, s.wantAccepted, "сценарий %d", i+1)
		assert.Equal(t, w.blocked, s.wantBlocked, "сценарий %d", i+1)
	}
}

func TestDemoEventsHaveUniqueIDs(t *testing.T) {
	seen := make(map[string]struct{})
	var total int

	for _, batch := range demoBatches() {
		for _, event := range batch.events() {
			total++
			assert.NotEmpty(t, event.EventID)
			assert.NotEmpty(t, event.UserID)
			assert.NotEmpty(t, event.Query)
			assert.Positive(t, event.Timestamp)

			_, duplicate := seen[event.EventID]
			assert.False(t, duplicate, "event_id повторяется: %s", event.EventID)
			seen[event.EventID] = struct{}{}
		}
	}

	assert.Equal(t, 15, total)
}

func TestNewEventID(t *testing.T) {
	const n = 1000
	seen := make(map[string]struct{}, n)

	for i := 0; i < n; i++ {
		id := newEventID()
		assert.True(t, strings.HasPrefix(id, "evt-"), "id=%q", id)
		assert.Len(t, id, len("evt-")+32, "id=%q", id)

		_, duplicate := seen[id]
		assert.False(t, duplicate, "event_id повторяется: %s", id)
		seen[id] = struct{}{}
	}
}

type captureWriter struct {
	calls       int
	hasDeadline bool
	messages    []kafka.Message
	err         error
}

func (w *captureWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	w.calls++
	_, w.hasDeadline = ctx.Deadline()
	w.messages = append(w.messages, msgs...)
	return w.err
}

func TestSendBatchWritesAllEventsInOneCall(t *testing.T) {
	events := demoBatches()[0].events()
	writer := &captureWriter{}

	require.NoError(t, sendBatch(writer, events))

	assert.Equal(t, 1, writer.calls, "батч должен уходить одним WriteMessages")
	assert.True(t, writer.hasDeadline, "контекст отправки должен иметь таймаут")
	require.Len(t, writer.messages, len(events))

	for i, msg := range writer.messages {
		var got models.SearchEvent
		require.NoError(t, json.Unmarshal(msg.Value, &got))
		assert.Equal(t, events[i].EventID, got.EventID)
		assert.Equal(t, events[i].UserID, got.UserID)
		assert.Equal(t, events[i].Query, got.Query)
		assert.Equal(t, events[i].Timestamp, got.Timestamp)
		assert.Equal(t, []byte(events[i].Query), msg.Key, "ключ сообщения — query для hash-партиционирования")
	}
}

func TestSendBatchPropagatesWriteError(t *testing.T) {
	wantErr := errors.New("kafka недоступна")
	writer := &captureWriter{err: wantErr}

	err := sendBatch(writer, demoBatches()[0].events())

	require.Error(t, err)
	assert.ErrorIs(t, err, wantErr)
	assert.Equal(t, 1, writer.calls)
}

func TestSendBatchRejectsInvalidEventBeforeWrite(t *testing.T) {
	events := []models.SearchEvent{
		{Query: "", Timestamp: 1716800000000, UserID: "usr_8a3f2b1c"},
	}
	writer := &captureWriter{}

	err := sendBatch(writer, events)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "валидация события")
	assert.Contains(t, err.Error(), "query")
	assert.Equal(t, 0, writer.calls, "невалидный батч не должен уходить в Kafka")
	assert.Empty(t, writer.messages)
}

func uniqueValues(values []string) map[string]struct{} {
	unique := make(map[string]struct{}, len(values))
	for _, v := range values {
		unique[v] = struct{}{}
	}
	return unique
}
