package storage

import (
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/GuruProger/trending-topk/internal/metrics"
)

// StopList хранит список заблокированных поисковых запросов.
// Используется для фильтрации нежелательных слов из топа.
type StopList struct {
	mu       sync.RWMutex
	words    map[string]bool
	filePath string // пусто — хранение только в памяти

	// persistMu сериализует запись файла, не блокируя горячий путь IsBlocked
	// на время fsync/rename.
	persistMu sync.Mutex
}

func NewStopList() *StopList {
	return NewStopListWithFile("")
}

// NewStopListWithFile создает стоп-лист и загружает слова из JSON-файла, если он задан.
// Отсутствие файла — нормальная ситуация (первый запуск); ошибки чтения логируются,
// сервис стартует с пустым списком и перезапишет файл при первом изменении.
func NewStopListWithFile(path string) *StopList {
	s := &StopList{
		words:    make(map[string]bool),
		filePath: path,
	}
	if path == "" {
		return s
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Error("не удалось прочитать стоп-лист", "path", path, "error", err)
		}
		return s
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return s
	}

	var words []string
	if err := json.Unmarshal(data, &words); err != nil {
		slog.Error("не удалось разобрать стоп-лист", "path", path, "error", err)
		return s
	}
	for _, word := range words {
		if word = strings.TrimSpace(word); word != "" {
			s.words[word] = true
		}
	}

	metrics.StopListSize.Set(float64(len(s.words)))
	return s
}

// Add добавляет слово в стоп-лист.
// Изменение применяется в памяти всегда; ошибка возвращается, если не удалось
// сохранить файл (для локального режима это индикатор сбоя персистентности).
func (s *StopList) Add(word string) error {
	s.mu.Lock()
	if s.words[word] {
		s.mu.Unlock()
		return nil
	}
	s.words[word] = true
	// Обновляем метрику после изменения размера
	metrics.StopListSize.Set(float64(len(s.words)))
	s.mu.Unlock()

	return s.persist()
}

// Remove удаляет слово из стоп-листа.
// Ошибка возвращается, если не удалось сохранить файл.
func (s *StopList) Remove(word string) error {
	s.mu.Lock()
	if !s.words[word] {
		s.mu.Unlock()
		return nil
	}
	delete(s.words, word)
	// Обновляем метрику после изменения размера
	metrics.StopListSize.Set(float64(len(s.words)))
	s.mu.Unlock()

	return s.persist()
}

// IsBlocked проверяет, находится ли слово в стоп-листе
func (s *StopList) IsBlocked(word string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.words[word]
}

// GetAll возвращает все слова из стоп-листа
func (s *StopList) GetAll() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.sortedWordsLocked()
}

func (s *StopList) sortedWordsLocked() []string {
	result := make([]string, 0, len(s.words))
	for word := range s.words {
		result = append(result, word)
	}
	// Детерминированный порядок ответа API и стабильные тесты.
	sort.Strings(result)
	return result
}

// persist атомарно сохраняет текущее состояние в файл.
// persistMu гарантирует, что параллельные изменения не перезапишут файл
// более старым снимком; сам снимок делается под коротким RLock.
func (s *StopList) persist() error {
	if s.filePath == "" {
		return nil
	}

	s.persistMu.Lock()
	defer s.persistMu.Unlock()

	s.mu.RLock()
	words := s.sortedWordsLocked()
	s.mu.RUnlock()

	data, err := json.MarshalIndent(words, "", "  ")
	if err != nil {
		slog.Error("не удалось сериализовать стоп-лист", "error", err)
		return err
	}
	data = append(data, '\n')

	dir := filepath.Dir(s.filePath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		slog.Error("не удалось создать каталог стоп-листа", "dir", dir, "error", err)
		return err
	}

	tmp, err := os.CreateTemp(dir, ".stoplist-*.tmp")
	if err != nil {
		slog.Error("не удалось создать временный файл стоп-листа", "dir", dir, "error", err)
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}

	if _, err := tmp.Write(data); err != nil {
		slog.Error("не удалось записать стоп-лист", "path", s.filePath, "error", err)
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		slog.Error("не удалось синхронизировать стоп-лист", "path", s.filePath, "error", err)
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		slog.Error("не удалось закрыть временный файл стоп-листа", "path", tmpName, "error", err)
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, s.filePath); err != nil {
		slog.Error("не удалось заменить файл стоп-листа", "path", s.filePath, "error", err)
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}
