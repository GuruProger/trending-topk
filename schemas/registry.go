// Package schemas содержит repo-local реестр версионированных схем
// Kafka-контракта search_events. Схема, манифест и валидатор встроены
// в бинарник через go:embed, поэтому внешний schema registry не нужен.
package schemas

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"unicode/utf8"
)

const (
	// SchemaID — логический идентификатор схемы в манифесте реестра.
	SchemaID = "search_event"

	// SchemaVersion — текущая версия канонического контракта.
	SchemaVersion = 1
)

const (
	// maxQueryLength совпадает с maxLength в JSON Schema и с дефолтом
	// STORAGE_MAX_QUERY_LENGTH. JSON Schema считает длину в символах
	// (Unicode code points), поэтому валидатор использует utf8.RuneCountInString.
	maxQueryLength = 256

	// maxUserIDLength ограничивает user_id в JSON Schema.
	maxUserIDLength = 256

	// maxEventIDLength ограничивает опциональный ключ идемпотентности.
	maxEventIDLength = 256
)

//go:embed search_event.v1.json
var searchEventSchemaV1 []byte

//go:embed registry.json
var registryJSON []byte

// SearchEventSchemaV1 возвращает копию встроенной JSON Schema
// search_event.v1.json (draft 2020-12). Копия защищает встроенные
// данные от изменения вызывающим кодом.
func SearchEventSchemaV1() []byte {
	return bytes.Clone(searchEventSchemaV1)
}

// RegistryJSON возвращает копию манифеста registry.json.
func RegistryJSON() []byte {
	return bytes.Clone(registryJSON)
}

// Registry — манифест repo-local реестра схем.
type Registry struct {
	Registry string  `json:"registry"`
	Schemas  []Entry `json:"schemas"`
}

// Entry описывает одну версию схемы в манифесте.
//
// Поле Compatibility задаёт политику совместимости для subject.
// Значение BACKWARD означает: новые версии схемы могут читать данные,
// записанные старыми версиями (consumer новой версии совместим с
// историческими сообщениями). Удаление или переименование обязательных
// полей без повышения major-версии запрещено.
type Entry struct {
	Subject       string `json:"subject"`
	SchemaID      string `json:"schema_id"`
	Version       int    `json:"version"`
	Format        string `json:"format"`
	File          string `json:"file"`
	Compatibility string `json:"compatibility"`
}

// LoadRegistry разбирает встроенный registry.json и проверяет его
// минимальную целостность: имя реестра и хотя бы одна схема.
func LoadRegistry() (Registry, error) {
	var registry Registry
	if err := json.Unmarshal(registryJSON, &registry); err != nil {
		return Registry{}, fmt.Errorf("разбор манифеста реестра схем: %w", err)
	}
	if registry.Registry == "" {
		return Registry{}, errors.New("манифест реестра схем: пустое имя registry")
	}
	if len(registry.Schemas) == 0 {
		return Registry{}, errors.New("манифест реестра схем: нет ни одной схемы")
	}
	return registry, nil
}

// ValidateSearchEvent строго проверяет payload search_events по
// search_event.v1.json (draft 2020-12) без внешних зависимостей.
//
// Правила соответствуют JSON Schema:
//   - payload — ровно один JSON-объект без хвостовых данных;
//   - неизвестные поля запрещены (additionalProperties=false);
//   - query, timestamp и user_id обязательны;
//   - query — непустая строка не длиннее 256 символов;
//   - timestamp — целое JSON-число >= 1;
//   - user_id — строка не длиннее 256 символов (пустая допустима);
//   - event_id, если задан, — строка не длиннее 256 символов.
func ValidateSearchEvent(payload []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()

	var fields map[string]json.RawMessage
	if err := decoder.Decode(&fields); err != nil {
		return fmt.Errorf("search_event: payload должен быть JSON-объектом: %w", err)
	}
	if fields == nil {
		return errors.New("search_event: payload должен быть JSON-объектом, получен null")
	}
	if err := ensureEOF(decoder); err != nil {
		return err
	}

	for name := range fields {
		switch name {
		case "query", "timestamp", "user_id", "event_id":
		default:
			return fmt.Errorf("search_event: неизвестное поле %q (additionalProperties=false)", name)
		}
	}

	query, ok := fields["query"]
	if !ok {
		return errors.New(`search_event: отсутствует обязательное поле "query"`)
	}
	if err := validateStringField("query", query, 1, maxQueryLength); err != nil {
		return err
	}

	timestamp, ok := fields["timestamp"]
	if !ok {
		return errors.New(`search_event: отсутствует обязательное поле "timestamp"`)
	}
	if err := validateTimestamp(timestamp); err != nil {
		return err
	}

	userID, ok := fields["user_id"]
	if !ok {
		return errors.New(`search_event: отсутствует обязательное поле "user_id"`)
	}
	if err := validateStringField("user_id", userID, 0, maxUserIDLength); err != nil {
		return err
	}

	if eventID, ok := fields["event_id"]; ok {
		if err := validateStringField("event_id", eventID, 0, maxEventIDLength); err != nil {
			return err
		}
	}

	return nil
}

// ensureEOF проверяет, что после JSON-объекта нет дополнительных токенов.
func ensureEOF(decoder *json.Decoder) error {
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("search_event: payload содержит данные после JSON-объекта")
		}
		return fmt.Errorf("search_event: некорректные данные после JSON-объекта: %w", err)
	}
	return nil
}

// validateStringField проверяет, что raw — строка в границах
// [minLength, maxLength] символов, как это делает JSON Schema.
func validateStringField(name string, raw json.RawMessage, minLength, maxLength int) error {
	if isJSONNull(raw) {
		return fmt.Errorf("search_event: поле %q должно быть строкой, получен null", name)
	}

	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return fmt.Errorf("search_event: поле %q должно быть строкой: %w", name, err)
	}

	length := utf8.RuneCountInString(value)
	if length < minLength {
		return fmt.Errorf("search_event: поле %q не должно быть пустым (minLength=%d)", name, minLength)
	}
	if length > maxLength {
		return fmt.Errorf(
			"search_event: поле %q длиннее %d символов (maxLength=%d, получено %d)",
			name, maxLength, maxLength, length,
		)
	}
	return nil
}

// validateTimestamp проверяет, что raw — целое JSON-число >= 1.
// Дробные значения, строки, bool и экспоненциальная запись отклоняются.
func validateTimestamp(raw json.RawMessage) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()

	token, err := decoder.Token()
	if err != nil {
		return fmt.Errorf(`search_event: поле "timestamp" должно быть целым числом: %w`, err)
	}
	number, ok := token.(json.Number)
	if !ok {
		switch token.(type) {
		case nil:
			return errors.New(`search_event: поле "timestamp" должно быть целым числом, получен null`)
		case string:
			return errors.New(`search_event: поле "timestamp" должно быть целым числом, получена строка`)
		case bool:
			return errors.New(`search_event: поле "timestamp" должно быть целым числом, получен bool`)
		default:
			return errors.New(`search_event: поле "timestamp" должно быть целым числом`)
		}
	}

	timestamp, err := strconv.ParseInt(number.String(), 10, 64)
	if err != nil {
		return fmt.Errorf(
			`search_event: поле "timestamp" должно быть целым числом (получено %q)`,
			number.String(),
		)
	}
	if timestamp < 1 {
		return fmt.Errorf(
			`search_event: поле "timestamp" должно быть > 0 (minimum=1, получено %d)`,
			timestamp,
		)
	}
	return nil
}

// isJSONNull сообщает, содержит ли raw литерал null.
func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}
