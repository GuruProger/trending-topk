package storage

import (
	"encoding/json"
	"errors"
	"log"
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
			log.Printf("Не удалось прочитать стоп-лист %s: %v", path, err)
		}
		return s
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return s
	}

	var words []string
	if err := json.Unmarshal(data, &words); err != nil {
		log.Printf("Не удалось разобрать стоп-лист %s: %v", path, err)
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

// Add добавляет слово в стоп-лист
func (s *StopList) Add(word string) {
	s.mu.Lock()
	if s.words[word] {
		s.mu.Unlock()
		return
	}
	s.words[word] = true
	// Обновляем метрику после изменения размера
	metrics.StopListSize.Set(float64(len(s.words)))
	s.mu.Unlock()

	s.persist()
}

// Remove удаляет слово из стоп-листа
func (s *StopList) Remove(word string) {
	s.mu.Lock()
	if !s.words[word] {
		s.mu.Unlock()
		return
	}
	delete(s.words, word)
	// Обновляем метрику после изменения размера
	metrics.StopListSize.Set(float64(len(s.words)))
	s.mu.Unlock()

	s.persist()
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
func (s *StopList) persist() {
	if s.filePath == "" {
		return
	}

	s.persistMu.Lock()
	defer s.persistMu.Unlock()

	s.mu.RLock()
	words := s.sortedWordsLocked()
	s.mu.RUnlock()

	data, err := json.MarshalIndent(words, "", "  ")
	if err != nil {
		log.Printf("Не удалось сериализовать стоп-лист: %v", err)
		return
	}
	data = append(data, '\n')

	dir := filepath.Dir(s.filePath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		log.Printf("Не удалось создать каталог стоп-листа %s: %v", dir, err)
		return
	}

	tmp, err := os.CreateTemp(dir, ".stoplist-*.tmp")
	if err != nil {
		log.Printf("Не удалось создать временный файл стоп-листа: %v", err)
		return
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}

	if _, err := tmp.Write(data); err != nil {
		log.Printf("Не удалось записать стоп-лист: %v", err)
		cleanup()
		return
	}
	if err := tmp.Sync(); err != nil {
		log.Printf("Не удалось синхронизировать стоп-лист: %v", err)
		cleanup()
		return
	}
	if err := tmp.Close(); err != nil {
		log.Printf("Не удалось закрыть временный файл стоп-листа: %v", err)
		_ = os.Remove(tmpName)
		return
	}
	if err := os.Rename(tmpName, s.filePath); err != nil {
		log.Printf("Не удалось заменить файл стоп-листа %s: %v", s.filePath, err)
		_ = os.Remove(tmpName)
	}
}
