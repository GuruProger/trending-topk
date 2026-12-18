package observability

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

// NewLogger создаёт JSON-логгер с заданным уровнем.
// Неизвестный уровень трактуется как info, чтобы опечатка в LOG_LEVEL
// не мешала сервису запуститься.
func NewLogger(level string, out io.Writer) *slog.Logger {
	if out == nil {
		out = os.Stderr
	}
	return slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{
		Level: ParseLogLevel(level),
	}))
}

// ParseLogLevel преобразует строковый уровень из конфигурации в slog.Level.
func ParseLogLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
