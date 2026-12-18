package consumer

import (
	"testing"
	"time"

	"github.com/GuruProger/trending-topk/internal/storage"
)

const (
	benchIDPrefix = `{"event_id":"evt-`
	benchIDWidth  = 20
	benchPayload  = `{"event_id":"evt-00000000000000000000","query":"iphone 17","timestamp":0,"user_id":""}`
)

// setBenchEventID записывает десятичный номер в фиксированное поле event_id
// без аллокаций, чтобы бенчмарк измерял handleMessage, а не генерацию JSON.
func setBenchEventID(payload []byte, idStart, idEnd, n int) {
	for i := idStart; i < idEnd; i++ {
		payload[i] = '0'
	}
	pos := idEnd
	for n > 0 && pos > idStart {
		pos--
		payload[pos] = byte('0' + n%10)
		n /= 10
	}
}

func newBenchConsumer() *KafkaConsumer {
	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	c := &KafkaConsumer{storage: store}
	WithDedupCacheSize(100000)(c)
	return c
}

// BenchmarkHandleMessage_DedupUnique измеряет полный путь нового event_id:
// JSON decode, валидация, LRU miss + вставка, storage.Add.
func BenchmarkHandleMessage_DedupUnique(b *testing.B) {
	c := newBenchConsumer()
	payload := []byte(benchPayload)
	idStart := len(benchIDPrefix)
	idEnd := idStart + benchIDWidth

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		setBenchEventID(payload, idStart, idEnd, i)
		c.handleMessage(payload)
	}
}

// BenchmarkHandleMessage_DedupDuplicate измеряет горячий путь повторов:
// JSON decode, валидация, LRU hit (storage.Add не вызывается).
func BenchmarkHandleMessage_DedupDuplicate(b *testing.B) {
	c := newBenchConsumer()
	payload := []byte(benchPayload)
	c.handleMessage(payload) // прогреваем кэш: дальше все сообщения — дубликаты

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.handleMessage(payload)
	}
}
