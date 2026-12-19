package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

const (
	// windowSnapshotVersion — версия формата снапшота окна.
	windowSnapshotVersion = 1
	// snapshotRedisTimeout ограничивает операции сохранения/загрузки снапшота.
	snapshotRedisTimeout = 3 * time.Second
)

// ErrSnapshotUnsupported возвращается для хранилищ, не поддерживающих снапшоты.
var ErrSnapshotUnsupported = errors.New("storage does not support window snapshots")

// WindowSnapshot — сериализуемое состояние скользящего окна одной реплики.
// Buckets содержат только непустые бакеты; Shard задаёт in-process шард,
// в который нужно вернуть бакет при восстановлении.
type WindowSnapshot struct {
	Version       int              `json:"version"`
	CreatedAt     time.Time        `json:"created_at"`
	WindowSeconds int64            `json:"window_seconds"`
	BucketSeconds int64            `json:"bucket_seconds"`
	BucketCount   int              `json:"bucket_count"`
	Shards        int              `json:"shards"`
	Buckets       []SnapshotBucket `json:"buckets"`
}

// SnapshotBucket — один непустой бакет окна.
type SnapshotBucket struct {
	Shard     int            `json:"shard"`
	Timestamp int64          `json:"timestamp"` // номер бакета (unix seconds / bucketSeconds)
	Queries   map[string]int `json:"queries"`
}

// SnapshotStore хранит сериализованный снапшот окна (например, в Redis).
type SnapshotStore interface {
	Load(ctx context.Context) ([]byte, error)
	Save(ctx context.Context, data []byte) error
}

// RedisSnapshotStore хранит снапшот реплики в Redis по ключу
// <prefix>:window:<replica_id> с TTL: устаревшие снапшоты истекают сами.
type RedisSnapshotStore struct {
	client *redis.Client
	key    string
	ttl    time.Duration
}

// NewRedisSnapshotStore создаёт Redis-хранилище снапшотов для реплики.
func NewRedisSnapshotStore(client *redis.Client, prefix, replicaID string, ttl time.Duration) *RedisSnapshotStore {
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	replicaID = sanitizeSnapshotKeyPart(replicaID)
	return &RedisSnapshotStore{
		client: client,
		key:    normalizeRedisPrefix(prefix) + ":window:" + replicaID,
		ttl:    ttl,
	}
}

// Key возвращает ключ Redis (для диагностики и тестов).
func (s *RedisSnapshotStore) Key() string { return s.key }

// Load читает снапшот; отсутствие ключа возвращает (nil, nil).
func (s *RedisSnapshotStore) Load(ctx context.Context) ([]byte, error) {
	opCtx, cancel := context.WithTimeout(ctx, snapshotRedisTimeout)
	defer cancel()
	data, err := s.client.Get(opCtx, s.key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("redis GET %s: %w", s.key, err)
	}
	return data, nil
}

// Save записывает снапшот с TTL.
func (s *RedisSnapshotStore) Save(ctx context.Context, data []byte) error {
	opCtx, cancel := context.WithTimeout(ctx, snapshotRedisTimeout)
	defer cancel()
	if err := s.client.Set(opCtx, s.key, data, s.ttl).Err(); err != nil {
		return fmt.Errorf("redis SET %s: %w", s.key, err)
	}
	return nil
}

func sanitizeSnapshotKeyPart(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "default"
	}
	var b strings.Builder
	for _, r := range value {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// WindowSnapshotManager периодически сохраняет окно и восстанавливает его на старте.
// Ошибки снапшотов не фатальны: сервис продолжает работать без прогрева.
type WindowSnapshotManager struct {
	store     TrendingStorage
	snapshots SnapshotStore
	interval  time.Duration
	logger    *slog.Logger
	now       func() time.Time
}

// NewWindowSnapshotManager создаёт менеджер снапшотов окна.
func NewWindowSnapshotManager(store TrendingStorage, snapshots SnapshotStore, interval time.Duration, logger *slog.Logger) *WindowSnapshotManager {
	if interval <= 0 {
		interval = 10 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &WindowSnapshotManager{
		store:     store,
		snapshots: snapshots,
		interval:  interval,
		logger:    logger,
		now:       time.Now,
	}
}

// Restore загружает снапшот и восстанавливает окно. Возвращает число
// восстановленных уникальных query (0, если снапшота нет или он устарел).
func (m *WindowSnapshotManager) Restore(ctx context.Context) (int, error) {
	if m.snapshots == nil || m.store == nil {
		return 0, nil
	}
	data, err := m.snapshots.Load(ctx)
	if err != nil {
		metrics.WindowSnapshotTotal.WithLabelValues("error").Inc()
		return 0, err
	}
	if len(data) == 0 {
		metrics.WindowSnapshotTotal.WithLabelValues("empty").Inc()
		return 0, nil
	}

	var snap WindowSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		metrics.WindowSnapshotTotal.WithLabelValues("error").Inc()
		return 0, fmt.Errorf("разбор снапшота окна: %w", err)
	}
	restored, err := RestoreWindowAt(m.store, snap, m.now())
	if err != nil {
		metrics.WindowSnapshotTotal.WithLabelValues("error").Inc()
		return 0, err
	}
	if restored == 0 {
		metrics.WindowSnapshotTotal.WithLabelValues("stale").Inc()
		return 0, nil
	}
	metrics.WindowSnapshotTotal.WithLabelValues("restored").Inc()
	metrics.WindowSnapshotRestoredQueries.Set(float64(restored))
	m.logger.Info("окно восстановлено из снапшота",
		"queries", restored, "created_at", snap.CreatedAt, "age", m.now().Sub(snap.CreatedAt).String())
	return restored, nil
}

// Snapshot сохраняет текущее состояние окна.
func (m *WindowSnapshotManager) Snapshot(ctx context.Context) error {
	if m.snapshots == nil || m.store == nil {
		return nil
	}
	start := time.Now()
	snap, err := SnapshotWindowAt(m.store, m.now())
	if err != nil {
		metrics.WindowSnapshotTotal.WithLabelValues("error").Inc()
		return err
	}
	data, err := json.Marshal(snap)
	if err != nil {
		metrics.WindowSnapshotTotal.WithLabelValues("error").Inc()
		return fmt.Errorf("сериализация снапшота окна: %w", err)
	}
	if err := m.snapshots.Save(ctx, data); err != nil {
		metrics.WindowSnapshotTotal.WithLabelValues("error").Inc()
		return err
	}
	metrics.WindowSnapshotDuration.Observe(time.Since(start).Seconds())
	metrics.WindowSnapshotTotal.WithLabelValues("saved").Inc()
	metrics.WindowSnapshotLastSuccessTimestamp.Set(float64(time.Now().Unix()))
	metrics.WindowSnapshotSizeBytes.Set(float64(len(data)))
	m.logger.Debug("снапшот окна сохранён", "bytes", len(data), "duration", time.Since(start).String())
	return nil
}

// Run сохраняет снапшоты каждые interval до отмены контекста.
func (m *WindowSnapshotManager) Run(ctx context.Context) {
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := m.Snapshot(ctx); err != nil {
				m.logger.Warn("не удалось сохранить снапшот окна (fail-open)", "error", err)
			}
		}
	}
}

// SnapshotWindowAt снимает снапшот окна на момент now.
func SnapshotWindowAt(store TrendingStorage, now time.Time) (WindowSnapshot, error) {
	switch s := store.(type) {
	case *RingBufferStorage:
		return s.snapshotWindowAt(now, 0), nil
	case *ShardedStorage:
		return s.snapshotWindowAt(now), nil
	default:
		return WindowSnapshot{}, ErrSnapshotUnsupported
	}
}

// SnapshotWindow снимает снапшот окна на текущий момент.
func SnapshotWindow(store TrendingStorage) (WindowSnapshot, error) {
	return SnapshotWindowAt(store, time.Now())
}

// RestoreWindowAt восстанавливает окно из снапшота, отбрасывая бакеты старше
// скользящего окна относительно now. Возвращает число восстановленных query.
func RestoreWindowAt(store TrendingStorage, snap WindowSnapshot, now time.Time) (int, error) {
	switch s := store.(type) {
	case *RingBufferStorage:
		return s.restoreWindowAt(snap, now)
	case *ShardedStorage:
		return s.restoreWindowAt(snap, now)
	default:
		return 0, ErrSnapshotUnsupported
	}
}

// RestoreWindow восстанавливает окно из снапшота на текущий момент.
func RestoreWindow(store TrendingStorage, snap WindowSnapshot) (int, error) {
	return RestoreWindowAt(store, snap, time.Now())
}

func (s *RingBufferStorage) snapshotWindowAt(now time.Time, shard int) WindowSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return WindowSnapshot{
		Version:       windowSnapshotVersion,
		CreatedAt:     now,
		WindowSeconds: int64(s.bucketCount) * s.bucketSeconds,
		BucketSeconds: s.bucketSeconds,
		BucketCount:   s.bucketCount,
		Shards:        1,
		Buckets:       s.snapshotBucketsLocked(now, shard),
	}
}

func (s *RingBufferStorage) snapshotBucketsLocked(now time.Time, shard int) []SnapshotBucket {
	nowBucket := now.Unix() / s.bucketSeconds
	cutoff := nowBucket - int64(s.bucketCount)
	buckets := make([]SnapshotBucket, 0, s.bucketCount)
	for _, bucket := range s.buckets {
		if bucket.Timestamp == -1 || len(bucket.Queries) == 0 || bucket.Timestamp <= cutoff {
			continue
		}
		queries := make(map[string]int, len(bucket.Queries))
		for query, count := range bucket.Queries {
			queries[query] = count
		}
		buckets = append(buckets, SnapshotBucket{
			Shard:     shard,
			Timestamp: bucket.Timestamp,
			Queries:   queries,
		})
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].Timestamp < buckets[j].Timestamp })
	return buckets
}

func (s *ShardedStorage) snapshotWindowAt(now time.Time) WindowSnapshot {
	snap := WindowSnapshot{
		Version:   windowSnapshotVersion,
		CreatedAt: now,
		Shards:    len(s.shards),
	}
	if len(s.shards) > 0 {
		first := s.shards[0]
		snap.WindowSeconds = int64(first.bucketCount) * first.bucketSeconds
		snap.BucketSeconds = first.bucketSeconds
		snap.BucketCount = first.bucketCount
	}
	for i, shard := range s.shards {
		shard.mu.RLock()
		buckets := shard.snapshotBucketsLocked(now, i)
		shard.mu.RUnlock()
		snap.Buckets = append(snap.Buckets, buckets...)
	}
	return snap
}

func validateWindowSnapshot(snap WindowSnapshot, bucketSeconds int64, bucketCount, shards int) error {
	if snap.Version != windowSnapshotVersion {
		return fmt.Errorf("неподдерживаемая версия снапшота окна: %d", snap.Version)
	}
	if snap.BucketSeconds != bucketSeconds || snap.BucketCount != bucketCount || snap.WindowSeconds != int64(bucketCount)*bucketSeconds {
		return fmt.Errorf("параметры снапшота (bucket=%ds, count=%d, window=%ds) не совпадают с конфигурацией (bucket=%ds, count=%d)",
			snap.BucketSeconds, snap.BucketCount, snap.WindowSeconds, bucketSeconds, bucketCount)
	}
	if snap.Shards != shards {
		return fmt.Errorf("число шардов в снапшоте (%d) не совпадает с конфигурацией (%d)", snap.Shards, shards)
	}
	return nil
}

// restoreBuckets распределяет валидные бакеты снапшота по шардам.
// Возвращает map[shard]map[index]Bucket и максимальный номер бакета.
func restoreBuckets(snap WindowSnapshot, now time.Time, bucketSeconds int64, bucketCount, shards, maxQueryLength, maxUniqueQueries int) (map[int]map[int]*Bucket, map[int]int64, error) {
	nowBucket := now.Unix() / bucketSeconds
	cutoff := nowBucket - int64(bucketCount)

	byShard := make(map[int]map[int]*Bucket, shards)
	current := make(map[int]int64, shards)
	unique := make(map[int]map[string]struct{}, shards)
	totalUnique := 0

	for _, sb := range snap.Buckets {
		if sb.Shard < 0 || sb.Shard >= shards {
			return nil, nil, fmt.Errorf("снапшот содержит недопустимый шард %d", sb.Shard)
		}
		if sb.Timestamp <= cutoff {
			continue
		}
		if byShard[sb.Shard] == nil {
			byShard[sb.Shard] = make(map[int]*Bucket, bucketCount)
			unique[sb.Shard] = make(map[string]struct{})
		}
		idx := int(sb.Timestamp % int64(bucketCount))
		if existing, ok := byShard[sb.Shard][idx]; ok && existing.Timestamp >= sb.Timestamp {
			continue
		}
		bucket := &Bucket{Timestamp: sb.Timestamp, Queries: make(map[string]int, len(sb.Queries))}
		for query, count := range sb.Queries {
			if count <= 0 || query == "" {
				continue
			}
			if maxQueryLength > 0 && len(query) > maxQueryLength {
				continue
			}
			bucket.Queries[query] += count
			if _, ok := unique[sb.Shard][query]; !ok {
				unique[sb.Shard][query] = struct{}{}
				totalUnique++
			}
		}
		if len(bucket.Queries) == 0 {
			continue
		}
		byShard[sb.Shard][idx] = bucket
		if sb.Timestamp > current[sb.Shard] {
			current[sb.Shard] = sb.Timestamp
		}
	}

	limit := maxUniqueQueries * shards
	if maxUniqueQueries > 0 && totalUnique > limit {
		return nil, nil, fmt.Errorf("снапшот содержит %d уникальных query, лимит %d", totalUnique, limit)
	}
	return byShard, current, nil
}

func (s *RingBufferStorage) restoreWindowAt(snap WindowSnapshot, now time.Time) (int, error) {
	if err := validateWindowSnapshot(snap, s.bucketSeconds, s.bucketCount, 1); err != nil {
		return 0, err
	}
	byShard, current, err := restoreBuckets(snap, now, s.bucketSeconds, s.bucketCount, 1, s.maxQueryLength, s.maxUniqueQueries)
	if err != nil {
		return 0, err
	}
	buckets := byShard[0]
	if len(buckets) == 0 {
		return 0, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, bucket := range s.buckets {
		bucket.Timestamp = -1
		bucket.Queries = make(map[string]int)
	}
	s.aggregated = make(map[string]int)
	s.totalEvents = 0
	for idx, bucket := range buckets {
		s.buckets[idx] = bucket
		for query, count := range bucket.Queries {
			s.aggregated[query] += count
			s.totalEvents += int64(count)
		}
	}
	s.currentBucket = current[0]
	s.invalidateCacheLocked()
	s.syncCountersLocked()
	return len(s.aggregated), nil
}

func (s *ShardedStorage) restoreWindowAt(snap WindowSnapshot, now time.Time) (int, error) {
	if len(s.shards) == 0 {
		return 0, nil
	}
	first := s.shards[0]
	if err := validateWindowSnapshot(snap, first.bucketSeconds, first.bucketCount, len(s.shards)); err != nil {
		return 0, err
	}
	byShard, current, err := restoreBuckets(snap, now, first.bucketSeconds, first.bucketCount, len(s.shards), first.maxQueryLength, first.maxUniqueQueries)
	if err != nil {
		return 0, err
	}

	total := 0
	for i, shard := range s.shards {
		buckets := byShard[i]
		if len(buckets) == 0 {
			continue
		}
		shard.mu.Lock()
		for _, bucket := range shard.buckets {
			bucket.Timestamp = -1
			bucket.Queries = make(map[string]int)
		}
		shard.aggregated = make(map[string]int)
		shard.totalEvents = 0
		for idx, bucket := range buckets {
			shard.buckets[idx] = bucket
			for query, count := range bucket.Queries {
				shard.aggregated[query] += count
				shard.totalEvents += int64(count)
			}
		}
		shard.currentBucket = current[i]
		shard.invalidateCacheLocked()
		shard.syncCountersLocked()
		total += len(shard.aggregated)
		shard.mu.Unlock()
	}
	s.refreshGauges()
	return total, nil
}

func (s *RingBufferStorage) invalidateCacheLocked() {
	s.cachedTop = nil
	s.cacheValidUntil = time.Time{}
}
