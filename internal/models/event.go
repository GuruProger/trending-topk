package models

type SearchEvent struct {
	Query string `json:"query"`

	Timestamp int64 `json:"timestamp"`

	UserID string `json:"user_id"`

	// EventID опционален: если задан, consumer дедуплицирует повторные
	// доставки одного события (at-least-once семантика Kafka).
	EventID string `json:"event_id,omitempty"`
}
