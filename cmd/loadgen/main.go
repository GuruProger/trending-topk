// Command loadgen генерирует реалистичный поток search_events в Kafka для
// нагрузочных/soak-проверок: валидные события, дубли (event_id) и poison-сообщения.
// Ключ сообщения — query, поэтому kafka.Writer с balancer'ом Hash раскладывает
// события одного запроса по одной партиции.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/GuruProger/trending-topk/internal/models"
)

type genConfig struct {
	brokers       []string
	topic         string
	duration      time.Duration
	rate          int
	duplicateRate float64
	poisonRate    float64
	hotQuery      string
	hotShare      float64
	queries       int
	users         int
	batchSize     int
	batchTimeout  time.Duration
	seed          int64
}

func (c *genConfig) validate() error {
	if len(c.brokers) == 0 {
		return errors.New("нужен хотя бы один Kafka broker (-brokers)")
	}
	for _, b := range c.brokers {
		if strings.TrimSpace(b) == "" {
			return errors.New("brokers не должен содержать пустые адреса")
		}
	}
	if strings.TrimSpace(c.topic) == "" {
		return errors.New("topic не может быть пустым")
	}
	if c.duration <= 0 {
		return errors.New("duration должна быть положительной")
	}
	if c.rate <= 0 {
		return errors.New("rate должен быть положительным (событий/с)")
	}
	if c.duplicateRate < 0 || c.duplicateRate > 1 {
		return errors.New("duplicate-rate должен быть в диапазоне 0..1")
	}
	if c.poisonRate < 0 || c.poisonRate > 1 {
		return errors.New("poison-rate должен быть в диапазоне 0..1")
	}
	if c.hotShare < 0 || c.hotShare > 1 {
		return errors.New("hot-share должен быть в диапазоне 0..1")
	}
	trimmedHotQuery := strings.TrimSpace(c.hotQuery)
	if c.hotQuery != "" && trimmedHotQuery == "" {
		return errors.New("hot-query не может состоять только из пробелов")
	}
	if trimmedHotQuery != "" && c.hotShare <= 0 {
		return errors.New("при заданном hot-query hot-share должен быть > 0")
	}
	if c.hotShare > 0 && trimmedHotQuery == "" {
		return errors.New("при hot-share > 0 hot-query не может быть пустым")
	}
	if c.queries <= 0 {
		return errors.New("queries должен быть положительным")
	}
	if c.users <= 0 {
		return errors.New("users должен быть положительным")
	}
	if c.batchSize <= 0 {
		return errors.New("batch-size должен быть положительным")
	}
	if c.batchTimeout <= 0 {
		return errors.New("batch-timeout должен быть положительным")
	}
	return nil
}

type batchWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

type runStats struct {
	generated  int64
	valid      int64
	duplicates int64
	poison     int64
	sent       int64
	errors     int64
	elapsed    time.Duration
}

// run генерирует поток с заданной интенсивностью и пишет батчами через writer.
// Дедлайн duration измеряется от старта run; ctx позволяет прервать генерацию
// сигналом (например, SIGINT).
func run(ctx context.Context, cfg genConfig, writer batchWriter, out io.Writer) (runStats, error) {
	if err := cfg.validate(); err != nil {
		return runStats{}, err
	}
	if writer == nil {
		return runStats{}, errors.New("writer не задан")
	}

	seed := cfg.seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	rng := rand.New(rand.NewSource(seed))

	interval := time.Second / time.Duration(cfg.rate)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	batchTimer := time.NewTimer(cfg.batchTimeout)
	defer batchTimer.Stop()
	deadline := time.NewTimer(cfg.duration)
	defer deadline.Stop()

	start := time.Now()
	stats := runStats{}
	batch := make([]kafka.Message, 0, cfg.batchSize)
	var seq int64

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := writer.WriteMessages(ctx, batch...); err != nil {
			stats.errors++
			return fmt.Errorf("запись батча из %d сообщений: %w", len(batch), err)
		}
		stats.sent += int64(len(batch))
		batch = batch[:0]
		return nil
	}

	resetBatchTimer := func() {
		if !batchTimer.Stop() {
			select {
			case <-batchTimer.C:
			default:
			}
		}
		batchTimer.Reset(cfg.batchTimeout)
	}

	for {
		select {
		case <-ctx.Done():
			stats.elapsed = time.Since(start)
			return stats, ctx.Err()
		case <-deadline.C:
			if err := flush(); err != nil {
				stats.elapsed = time.Since(start)
				return stats, err
			}
			stats.elapsed = time.Since(start)
			if out != nil {
				_, _ = fmt.Fprintln(out, formatSummary(stats))
			}
			return stats, nil
		case <-batchTimer.C:
			if err := flush(); err != nil {
				stats.elapsed = time.Since(start)
				return stats, err
			}
			resetBatchTimer()
		case <-ticker.C:
			seq++
			stats.generated++
			nowMs := time.Now().UnixMilli()

			if rng.Float64() < cfg.poisonRate {
				stats.poison++
				var payload []byte
				if rng.Intn(2) == 0 {
					payload = []byte(`{"query":`)
				} else {
					payload = []byte(fmt.Sprintf(`{"query":"","user_id":"loadu-%04d","timestamp":%d,"event_id":"poison-%d"}`, rng.Intn(cfg.users), nowMs, seq))
				}
				batch = append(batch, kafka.Message{Key: []byte("poison"), Value: payload})
			} else {
				stats.valid++
				query := pickQuery(rng, cfg)
				user := fmt.Sprintf("loadu-%04d", rng.Intn(cfg.users))
				payload, err := json.Marshal(models.SearchEvent{
					EventID:   fmt.Sprintf("load-%d-%d", seed, seq),
					Query:     query,
					UserID:    user,
					Timestamp: nowMs,
				})
				if err != nil {
					stats.errors++
					stats.elapsed = time.Since(start)
					return stats, fmt.Errorf("маршалинг события: %w", err)
				}
				msg := kafka.Message{Key: []byte(query), Value: payload}
				batch = append(batch, msg)
				if rng.Float64() < cfg.duplicateRate {
					stats.duplicates++
					batch = append(batch, msg)
				}
			}

			if len(batch) >= cfg.batchSize {
				if err := flush(); err != nil {
					stats.elapsed = time.Since(start)
					return stats, err
				}
				resetBatchTimer()
			}
		}
	}
}

// pickQuery выбирает query для валидного события: с вероятностью hotShare
// используется фиксированный hotQuery, иначе — случайный из loadq-NNNN.
func pickQuery(rng *rand.Rand, cfg genConfig) string {
	if cfg.hotShare > 0 && rng.Float64() < cfg.hotShare {
		return cfg.hotQuery
	}
	return fmt.Sprintf("loadq-%04d", rng.Intn(cfg.queries))
}

func buildWriter(cfg genConfig) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(cfg.brokers...),
		Topic:        cfg.topic,
		Balancer:     &kafka.Hash{}, // hash(Message.Key) — тот же принцип, что и ShardedStorage
		RequiredAcks: kafka.RequireAll,
		BatchSize:    cfg.batchSize,
		BatchTimeout: cfg.batchTimeout,
		Async:        false,
	}
}

func formatSummary(s runStats) string {
	rate := 0.0
	if s.elapsed > 0 {
		rate = float64(s.sent) / s.elapsed.Seconds()
	}
	return fmt.Sprintf(
		"loadgen: duration=%s generated=%d valid=%d duplicates=%d poison=%d sent=%d errors=%d rate=%.1f msg/s",
		s.elapsed.Round(time.Millisecond), s.generated, s.valid, s.duplicates, s.poison, s.sent, s.errors, rate,
	)
}

func splitBrokers(raw string) []string {
	parts := strings.Split(raw, ",")
	brokers := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}
	return brokers
}

func parseConfig(args []string, getenv func(string) string, out io.Writer) (genConfig, error) {
	defaultBrokers := getenv("KAFKA_BROKERS")
	if defaultBrokers == "" {
		defaultBrokers = "localhost:9092"
	}
	defaultTopic := getenv("KAFKA_TOPIC")
	if defaultTopic == "" {
		defaultTopic = "search_events"
	}

	fs := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	fs.SetOutput(out)
	brokersRaw := fs.String("brokers", defaultBrokers, "Kafka brokers через запятую")
	topic := fs.String("topic", defaultTopic, "топик для записи")
	duration := fs.Duration("duration", 10*time.Second, "длительность генерации")
	rate := fs.Int("rate", 500, "интенсивность событий в секунду")
	duplicateRate := fs.Float64("duplicate-rate", 0.05, "доля событий, продублированных с тем же event_id")
	poisonRate := fs.Float64("poison-rate", 0.01, "доля poison-сообщений (invalid_json/invalid_query)")
	hotQuery := fs.String("hot-query", "", "фиксированный query для доли трафика hot-share")
	hotShare := fs.Float64("hot-share", 0, "доля валидных событий с hot-query (0..1)")
	queries := fs.Int("queries", 1000, "число уникальных query")
	users := fs.Int("users", 500, "число уникальных user_id")
	batchSize := fs.Int("batch-size", 100, "размер батча writer'а")
	batchTimeout := fs.Duration("batch-timeout", 200*time.Millisecond, "максимальная задержка батча")
	seed := fs.Int64("seed", 0, "seed генератора (0 — время)")

	if err := fs.Parse(args); err != nil {
		return genConfig{}, err
	}
	cfg := genConfig{
		brokers:       splitBrokers(*brokersRaw),
		topic:         strings.TrimSpace(*topic),
		duration:      *duration,
		rate:          *rate,
		duplicateRate: *duplicateRate,
		poisonRate:    *poisonRate,
		hotQuery:      *hotQuery,
		hotShare:      *hotShare,
		queries:       *queries,
		users:         *users,
		batchSize:     *batchSize,
		batchTimeout:  *batchTimeout,
		seed:          *seed,
	}
	if err := cfg.validate(); err != nil {
		return genConfig{}, err
	}
	return cfg, nil
}

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Getenv, os.Stderr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	writer := buildWriter(cfg)
	defer func() {
		if err := writer.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "loadgen: закрытие writer'а: %v\n", err)
		}
	}()

	stats, err := run(ctx, cfg, writer, os.Stdout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: %v (generated=%d sent=%d errors=%d)\n",
			err, stats.generated, stats.sent, stats.errors)
		os.Exit(1)
	}
}
