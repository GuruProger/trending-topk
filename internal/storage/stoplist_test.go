package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStopList_Add_And_IsBlocked(t *testing.T) {
	sl := NewStopList()

	// Изначально ничего не заблокировано
	assert.False(t, sl.IsBlocked("iphone"), "Слово не должно быть заблокировано изначально")

	// Добавляем слово
	sl.Add("iphone")
	assert.True(t, sl.IsBlocked("iphone"), "Добавленное слово должно быть заблокировано")
	assert.False(t, sl.IsBlocked("samsung"), "Другие слова не должны быть заблокированы")
}

func TestStopList_Remove(t *testing.T) {
	sl := NewStopList()

	sl.Add("iphone")
	require.True(t, sl.IsBlocked("iphone"))

	// Удаляем слово
	sl.Remove("iphone")
	assert.False(t, sl.IsBlocked("iphone"), "Удаленное слово не должно быть заблокировано")

	// Удаление несуществующего слова не должно паниковать
	assert.NotPanics(t, func() {
		sl.Remove("nonexistent")
	})
}

func TestStopList_Add_Duplicate(t *testing.T) {
	sl := NewStopList()

	// Добавляем одно и то же слово дважды
	sl.Add("iphone")
	sl.Add("iphone")

	assert.True(t, sl.IsBlocked("iphone"))

	// Удаляем один раз - должно разблокироваться
	sl.Remove("iphone")
	assert.False(t, sl.IsBlocked("iphone"))
}

func TestStopList_GetAll(t *testing.T) {
	sl := NewStopList()

	// Пустой список
	words := sl.GetAll()
	assert.Empty(t, words)

	// Добавляем несколько слов
	sl.Add("iphone")
	sl.Add("samsung")
	sl.Add("xiaomi")

	words = sl.GetAll()
	assert.Len(t, words, 3)
	assert.Contains(t, words, "iphone")
	assert.Contains(t, words, "samsung")
	assert.Contains(t, words, "xiaomi")
}

func TestStopList_ConcurrentAccess(t *testing.T) {
	sl := NewStopList()
	var wg sync.WaitGroup

	// Запускаем 100 горутин, которые одновременно добавляют и читают
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			word := "word"
			sl.Add(word)
			_ = sl.IsBlocked(word)
			sl.Remove(word)
		}(i)
	}

	wg.Wait()
	// Если дошли сюда без паники и deadlock - тест пройден
}

func TestStopList_CaseSensitive(t *testing.T) {
	sl := NewStopList()

	sl.Add("IPHONE")

	// Проверяем case sensitivity
	assert.True(t, sl.IsBlocked("IPHONE"))
	assert.False(t, sl.IsBlocked("iphone"), "Стоп-лист должен быть case-sensitive")
	assert.False(t, sl.IsBlocked("iPhone"))
}

func TestStopList_EmptyString(t *testing.T) {
	sl := NewStopList()

	// Пустая строка тоже может быть заблокирована
	sl.Add("")
	assert.True(t, sl.IsBlocked(""))

	sl.Remove("")
	assert.False(t, sl.IsBlocked(""))
}

func TestStopList_SpecialCharacters(t *testing.T) {
	sl := NewStopList()

	specialWords := []string{
		"iphone 17",
		"кроссовки!!!",
		"test@#$%",
		"  spaces  ",
	}

	for _, word := range specialWords {
		sl.Add(word)
		assert.True(t, sl.IsBlocked(word), "Слово со спецсимволами должно блокироваться")
	}
}

func TestStopList_PersistenceRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "stoplist.json")

	sl := NewStopListWithFile(path)
	sl.Add("spam")
	sl.Add("ads")

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var saved []string
	require.NoError(t, json.Unmarshal(data, &saved))
	assert.Equal(t, []string{"ads", "spam"}, saved)

	reloaded := NewStopListWithFile(path)
	assert.Equal(t, []string{"ads", "spam"}, reloaded.GetAll())

	reloaded.Remove("ads")
	reloadedAgain := NewStopListWithFile(path)
	assert.Equal(t, []string{"spam"}, reloadedAgain.GetAll())
}

func TestStopList_MissingOrCorruptFileStartsEmpty(t *testing.T) {
	dir := t.TempDir()

	missing := NewStopListWithFile(filepath.Join(dir, "missing.json"))
	assert.Empty(t, missing.GetAll())

	corruptPath := filepath.Join(dir, "corrupt.json")
	require.NoError(t, os.WriteFile(corruptPath, []byte("{not json"), 0o600))
	corrupt := NewStopListWithFile(corruptPath)
	assert.Empty(t, corrupt.GetAll())
}

func TestStopList_ConcurrentPersistenceKeepsValidFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stoplist.json")
	sl := NewStopListWithFile(path)

	const workers = 20
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sl.Add(fmt.Sprintf("word-%02d", id))
		}(i)
	}
	wg.Wait()

	reloaded := NewStopListWithFile(path)
	assert.Len(t, reloaded.GetAll(), workers)
}

func TestNewStorage_LoadsPersistedStopList(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stoplist.json")

	first := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, Options{
		CacheTTL:     500 * time.Millisecond,
		StopListFile: path,
	})
	first.GetStopList().Add("casino")

	second := NewRingBufferStorageWithOptions(5*time.Minute, time.Second, Options{
		CacheTTL:     500 * time.Millisecond,
		StopListFile: path,
	})
	assert.True(t, second.GetStopList().IsBlocked("casino"))
}

func TestStopList_LoadReadErrorAndRenameFailureKeepInMemoryState(t *testing.T) {
	// filePath — существующий каталог: чтение даёт ошибку (не ErrNotExist),
	// а последующая атомарная запись не может заменить каталог файлом.
	dir := t.TempDir()
	sl := NewStopListWithFile(dir)
	assert.Empty(t, sl.GetAll())

	sl.Add("spam")
	assert.True(t, sl.IsBlocked("spam"), "ошибка персистентности не должна ломать in-memory состояние")

	entries, err := os.ReadDir(filepath.Dir(dir))
	require.NoError(t, err)
	for _, entry := range entries {
		assert.False(t, strings.HasPrefix(entry.Name(), ".stoplist-"), "временный файл должен удаляться при ошибке rename")
	}
}

func TestStopList_MkdirFailureKeepsInMemoryState(t *testing.T) {
	base := t.TempDir()
	blockingFile := filepath.Join(base, "not-a-dir")
	require.NoError(t, os.WriteFile(blockingFile, []byte("x"), 0o600))

	sl := NewStopListWithFile(filepath.Join(blockingFile, "stoplist.json"))
	sl.Add("spam")

	assert.True(t, sl.IsBlocked("spam"), "ошибка MkdirAll не должна мешать изменению стоп-листа в памяти")
	info, err := os.Stat(blockingFile)
	require.NoError(t, err)
	assert.False(t, info.IsDir(), "файл на месте каталога не должен быть затёрт")
}
