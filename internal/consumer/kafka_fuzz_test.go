package consumer

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/models"
)

// sanitizeJSONString повторяет поведение encoding/json: невалидные байты UTF-8
// заменяются на U+FFFD при маршалинге/демаршалинге строки.
func sanitizeJSONString(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			b.WriteRune(utf8.RuneError)
		} else {
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

// FuzzHandleMessageRaw проверяет, что произвольные байты сообщения не паникуют
// consumer, а всё, что дошло до storage.Add, прошло валидацию.
func FuzzHandleMessageRaw(f *testing.F) {
	f.Add([]byte(`{"event_id":"evt-1","query":"iphone","timestamp":1716800000000,"user_id":"u1"}`))
	f.Add([]byte(`{"query":"","timestamp":0,"user_id":""}`))
	f.Add([]byte(`{"event_id":"evt-2","query":"samsung","timestamp":-5,"user_id":"u2"}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(``))
	f.Add([]byte(`{"query":"future","timestamp":9999999999999,"user_id":"u1"}`))

	f.Fuzz(func(t *testing.T, raw []byte) {
		store := newRecordingStorage()
		c := &KafkaConsumer{storage: store}
		WithDedupCacheSize(16)(c)

		c.handleMessage(raw)

		for _, event := range store.snapshot() {
			if event.Query == "" {
				t.Fatalf("событие с пустым query дошло до storage.Add: %+v", event)
			}
			if event.Timestamp <= 0 {
				t.Fatalf("событие с невалидным timestamp дошло до storage.Add: %+v", event)
			}
		}
	})
}

// FuzzHandleMessageNormalized подаёт структурно валидные события и проверяет
// нормализацию (пустой query, timestamp <= 0, будущий timestamp) и дедупликацию event_id.
func FuzzHandleMessageNormalized(f *testing.F) {
	f.Add("iphone", "user-1", "evt-1", int64(1716800000000))
	f.Add("", "user-1", "evt-1", int64(0))
	f.Add("samsung", "", "", int64(-1))
	f.Add("future-query", "user-2", "evt-2", int64(9999999999999))

	f.Fuzz(func(t *testing.T, query, userID, eventID string, timestamp int64) {
		store := newRecordingStorage()
		c := &KafkaConsumer{storage: store}
		WithDedupCacheSize(16)(c)

		payload, err := json.Marshal(models.SearchEvent{
			Query:     query,
			UserID:    userID,
			EventID:   eventID,
			Timestamp: timestamp,
		})
		require.NoError(t, err)

		before := time.Now().UnixMilli()
		c.handleMessage(payload)
		after := time.Now().UnixMilli()

		if query == "" {
			require.Empty(t, store.snapshot(), "пустой query должен отбрасываться")
			return
		}

		events := store.snapshot()
		require.Len(t, events, 1)
		switch {
		case timestamp <= 0:
			require.GreaterOrEqual(t, events[0].Timestamp, before)
			require.LessOrEqual(t, events[0].Timestamp, after)
		case timestamp > before+maxFutureSkew.Milliseconds():
			require.LessOrEqual(t, events[0].Timestamp, after, "будущий timestamp должен клампиться к now")
		default:
			require.Equal(t, timestamp, events[0].Timestamp)
		}
		require.Equal(t, sanitizeJSONString(query), events[0].Query)
		require.Equal(t, sanitizeJSONString(userID), events[0].UserID)

		// Повторная доставка: с event_id дедуплицируется, без него проходит снова.
		c.handleMessage(payload)
		if eventID != "" {
			require.Len(t, store.snapshot(), 1, "дубль event_id не должен доходить до storage")
		} else {
			require.Len(t, store.snapshot(), 2)
		}
	})
}
