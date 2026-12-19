package schemas_test

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/schemas"
)

func TestEmbeddedSchemaMatchesManifest(t *testing.T) {
	var schema map[string]any
	require.NoError(t, json.Unmarshal(schemas.SearchEventSchemaV1(), &schema))

	assert.Equal(t, "https://json-schema.org/draft/2020-12/schema", schema["$schema"])
	assert.Equal(t, "https://github.com/GuruProger/trending-topk/schemas/search_event.v1.json", schema["$id"])
	assert.Equal(t, "object", schema["type"])
	assert.Equal(t, false, schema["additionalProperties"])

	required, ok := schema["required"].([]any)
	require.True(t, ok, "required должен быть массивом")
	assert.ElementsMatch(t, []any{"query", "timestamp", "user_id"}, required)

	properties, ok := schema["properties"].(map[string]any)
	require.True(t, ok, "properties должен быть объектом")
	for _, field := range []string{"query", "timestamp", "user_id", "event_id"} {
		assert.Contains(t, properties, field)
	}

	registry, err := schemas.LoadRegistry()
	require.NoError(t, err)
	assert.Equal(t, "trending-topk", registry.Registry)
	require.Len(t, registry.Schemas, 1)

	entry := registry.Schemas[0]
	assert.Equal(t, "search_events-value", entry.Subject)
	assert.Equal(t, schemas.SchemaID, entry.SchemaID)
	assert.Equal(t, schemas.SchemaVersion, entry.Version)
	assert.Equal(t, "json-schema-2020-12", entry.Format)
	assert.Equal(t, "BACKWARD", entry.Compatibility)
	assert.Equal(t, "search_event.v1.json", entry.File)

	// Манифест обязан ссылаться на ту же схему, что встроена в бинарник.
	onDisk := readFile(t, entry.File)
	assert.True(t, bytes.Equal(schemas.SearchEventSchemaV1(), onDisk),
		"embedded schema и файл из манифеста должны совпадать")
}

func TestSearchEventSchemaV1ReturnsCopy(t *testing.T) {
	first := schemas.SearchEventSchemaV1()
	require.NotEmpty(t, first)

	original := first[0]
	first[0] = 'x'

	second := schemas.SearchEventSchemaV1()
	require.NotEmpty(t, second)
	assert.NotEqual(t, byte('x'), second[0])
	assert.Equal(t, original, second[0])
}

func TestLoadRegistryRoundTrip(t *testing.T) {
	registry, err := schemas.LoadRegistry()
	require.NoError(t, err)
	require.Len(t, registry.Schemas, 1)

	assert.Equal(t, "trending-topk", registry.Registry)
	assert.Equal(t, "search_events-value", registry.Schemas[0].Subject)
	assert.Equal(t, 1, registry.Schemas[0].Version)

	// RegistryJSON отдаёт исходный манифест, который парсится повторно.
	var roundTrip schemas.Registry
	require.NoError(t, json.Unmarshal(schemas.RegistryJSON(), &roundTrip))
	assert.Equal(t, registry, roundTrip)
}

func TestValidateSearchEventAcceptsExample(t *testing.T) {
	payload := readFile(t, "examples/search_event.valid.json")
	require.NoError(t, schemas.ValidateSearchEvent(payload))

	var event models.SearchEvent
	require.NoError(t, json.Unmarshal(payload, &event))
	assert.Equal(t, "iphone 17", event.Query)
	assert.Equal(t, int64(1716800000000), event.Timestamp)
	assert.Equal(t, "usr_8a3f2b1c", event.UserID)
	assert.Equal(t, "evt_8a3f2b1c", event.EventID)
}

func TestValidateSearchEventAcceptsModelsSearchEvent(t *testing.T) {
	tests := []struct {
		name  string
		event models.SearchEvent
	}{
		{
			name: "с event_id",
			event: models.SearchEvent{
				Query:     "iphone 17",
				Timestamp: 1716800000000,
				UserID:    "usr_8a3f2b1c",
				EventID:   "evt_8a3f2b1c",
			},
		},
		{
			name: "без event_id",
			event: models.SearchEvent{
				Query:     "iphone 17",
				Timestamp: 1716800000000,
				UserID:    "usr_8a3f2b1c",
			},
		},
		{
			name: "пустой user_id",
			event: models.SearchEvent{
				Query:     "iphone 17",
				Timestamp: 1716800000000,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload, err := json.Marshal(tt.event)
			require.NoError(t, err)
			require.NoError(t, schemas.ValidateSearchEvent(payload), "payload=%s", payload)
		})
	}
}

func TestValidateSearchEventAcceptsBoundaryValues(t *testing.T) {
	payload := validEvent(t, func(event map[string]any) {
		event["query"] = strings.Repeat("я", 256)
		event["user_id"] = strings.Repeat("u", 256)
		event["event_id"] = strings.Repeat("e", 256)
	})
	require.NoError(t, schemas.ValidateSearchEvent(payload))

	payload = validEvent(t, func(event map[string]any) {
		event["event_id"] = ""
	})
	require.NoError(t, schemas.ValidateSearchEvent(payload))
}

func TestValidateSearchEventRejects(t *testing.T) {
	tests := []struct {
		name          string
		payload       []byte
		wantSubstring string
	}{
		{
			name:          "malformed JSON",
			payload:       []byte(`{"query":`),
			wantSubstring: "JSON-объектом",
		},
		{
			name:          "trailing garbage",
			payload:       []byte(`{"query":"iphone 17","timestamp":1,"user_id":""} garbage`),
			wantSubstring: "после JSON-объекта",
		},
		{
			name:          "array",
			payload:       []byte(`[]`),
			wantSubstring: "JSON-объектом",
		},
		{
			name:          "null",
			payload:       []byte(`null`),
			wantSubstring: "null",
		},
		{
			name: "missing query",
			payload: validEvent(t, func(event map[string]any) {
				delete(event, "query")
			}),
			wantSubstring: `"query"`,
		},
		{
			name: "missing timestamp",
			payload: validEvent(t, func(event map[string]any) {
				delete(event, "timestamp")
			}),
			wantSubstring: `"timestamp"`,
		},
		{
			name: "missing user_id",
			payload: validEvent(t, func(event map[string]any) {
				delete(event, "user_id")
			}),
			wantSubstring: `"user_id"`,
		},
		{
			name: "empty query",
			payload: validEvent(t, func(event map[string]any) {
				event["query"] = ""
			}),
			wantSubstring: `"query"`,
		},
		{
			name: "non-string query",
			payload: validEvent(t, func(event map[string]any) {
				event["query"] = 123
			}),
			wantSubstring: `"query"`,
		},
		{
			name: "query too long",
			payload: validEvent(t, func(event map[string]any) {
				event["query"] = strings.Repeat("я", 257)
			}),
			wantSubstring: `"query"`,
		},
		{
			name: "timestamp zero",
			payload: validEvent(t, func(event map[string]any) {
				event["timestamp"] = 0
			}),
			wantSubstring: `"timestamp"`,
		},
		{
			name: "timestamp negative",
			payload: validEvent(t, func(event map[string]any) {
				event["timestamp"] = -1
			}),
			wantSubstring: `"timestamp"`,
		},
		{
			name: "timestamp float",
			payload: validEvent(t, func(event map[string]any) {
				event["timestamp"] = 1.5
			}),
			wantSubstring: `"timestamp"`,
		},
		{
			name:          "timestamp scientific notation",
			payload:       []byte(`{"query":"iphone 17","timestamp":1e3,"user_id":""}`),
			wantSubstring: `"timestamp"`,
		},
		{
			name: "timestamp string",
			payload: validEvent(t, func(event map[string]any) {
				event["timestamp"] = "1716800000000"
			}),
			wantSubstring: `"timestamp"`,
		},
		{
			name: "timestamp null",
			payload: validEvent(t, func(event map[string]any) {
				event["timestamp"] = nil
			}),
			wantSubstring: `"timestamp"`,
		},
		{
			name: "user_id non-string",
			payload: validEvent(t, func(event map[string]any) {
				event["user_id"] = 42
			}),
			wantSubstring: `"user_id"`,
		},
		{
			name: "user_id too long",
			payload: validEvent(t, func(event map[string]any) {
				event["user_id"] = strings.Repeat("u", 257)
			}),
			wantSubstring: `"user_id"`,
		},
		{
			name: "unknown field",
			payload: validEvent(t, func(event map[string]any) {
				event["extra"] = true
			}),
			wantSubstring: "additionalProperties",
		},
		{
			name: "event_id non-string",
			payload: validEvent(t, func(event map[string]any) {
				event["event_id"] = 1
			}),
			wantSubstring: `"event_id"`,
		},
		{
			name: "event_id too long",
			payload: validEvent(t, func(event map[string]any) {
				event["event_id"] = strings.Repeat("e", 257)
			}),
			wantSubstring: `"event_id"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := schemas.ValidateSearchEvent(tt.payload)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantSubstring)
		})
	}
}

// validEvent собирает канонический payload и применяет мутацию.
func validEvent(t *testing.T, mutate func(map[string]any)) []byte {
	t.Helper()

	event := map[string]any{
		"query":     "iphone 17",
		"timestamp": 1716800000000,
		"user_id":   "usr_8a3f2b1c",
	}
	mutate(event)

	payload, err := json.Marshal(event)
	require.NoError(t, err)
	return payload
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}
