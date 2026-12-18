#!/usr/bin/env bash
# Smoke-проверка стека: запускает демо-продюсер и убеждается, что события
# дошли до consumer'а (метрики) и видны в API.
set -euo pipefail

# Корень репозитория определяем относительно самого скрипта, без внешних утилит.
SCRIPT_PATH=${BASH_SOURCE[0]}
SCRIPT_DIR=${SCRIPT_PATH%/*}
if [[ $SCRIPT_DIR == "$SCRIPT_PATH" ]]; then
  SCRIPT_DIR=.
fi
ROOT_DIR=$(cd "$SCRIPT_DIR/.." && pwd)
cd "$ROOT_DIR"

API_URL=${API_URL:-http://localhost:8080}
API_URL=${API_URL%/}
export KAFKA_BROKERS=${KAFKA_BROKERS:-localhost:9092}
export KAFKA_TOPIC=${KAFKA_TOPIC:-search_events}

METRICS_URL="${API_URL}/metrics"
TRENDING_URL="${API_URL}/api/v1/trending?limit=10"

ACCEPTED_METRIC='trending_events_processed_total{status="accepted"}'
BLOCKED_METRIC='trending_events_processed_total{status="blocked_antibot"}'

# metric_value NAME — читает значение counter'а из /metrics по точному префиксу.
# Prometheus отдаёт значения как float, поэтому сравнение делаем в awk.
# Если метрики нет или /metrics недоступен — возвращает 0.
metric_value() {
  local name=$1
  local value
  value=$(
    { curl -fsS --max-time 2 "$METRICS_URL" 2>/dev/null || true; } |
      awk -v prefix="$name" '
        index($0, prefix) == 1 {
          rest = substr($0, length(prefix) + 1)
          # Префикс должен совпасть целиком: после него идёт пробел и значение.
          if (rest == "" || substr(rest, 1, 1) == " ") {
            # Разбиваем всю строку: префикс не содержит пробелов, значение — второе поле.
            # Пустой разделитель (FS по умолчанию) корректно игнорирует ведущие пробелы.
            split($0, parts)
            if (parts[2] != "") {
              print parts[2]
              found = 1
              exit
            }
          }
        }
        END {
          if (!found) print 0
        }
      '
  )
  printf '%s\n' "${value:-0}"
}

# float_delta_ge A B MIN — true, если A - B >= MIN.
float_delta_ge() {
  awk -v a="$1" -v b="$2" -v min="$3" 'BEGIN { exit !((a + 0) - (b + 0) >= (min + 0)) }'
}

# float_delta A B — разница A - B для отчёта.
float_delta() {
  awk -v a="$1" -v b="$2" 'BEGIN { printf "%g", a + 0 - (b + 0) }'
}

accepted_before=$(metric_value "$ACCEPTED_METRIC")
blocked_before=$(metric_value "$BLOCKED_METRIC")

echo "Smoke: запускаю демо-продюсер (KAFKA_BROKERS=$KAFKA_BROKERS, KAFKA_TOPIC=$KAFKA_TOPIC)"
go run ./cmd/producer

POLL_TIMEOUT=20
deadline=$((SECONDS + POLL_TIMEOUT))
accepted_after=$accepted_before
blocked_after=$blocked_before
last_trending=""

while ((SECONDS < deadline)); do
  accepted_after=$(metric_value "$ACCEPTED_METRIC")
  blocked_after=$(metric_value "$BLOCKED_METRIC")

  if float_delta_ge "$accepted_after" "$accepted_before" 9 &&
    float_delta_ge "$blocked_after" "$blocked_before" 6; then
    response=$(curl -sS --max-time 2 -w '\n%{http_code}' "$TRENDING_URL" 2>/dev/null || true)
    http_code=${response##*$'\n'}
    last_trending=${response%$'\n'*}
    if [[ $http_code == "200" ]] && printf '%s' "$last_trending" | grep -q '"queries"'; then
      echo "Smoke OK: accepted +$(float_delta "$accepted_after" "$accepted_before"), blocked_antibot +$(float_delta "$blocked_after" "$blocked_before")"
      exit 0
    fi
  fi
  sleep 1
done

# Таймаут: печатаем диагностику в stderr и завершаемся с ошибкой.
{
  echo "Smoke FAILED: за ${POLL_TIMEOUT}с не дождались ожидаемого прироста (accepted +9, blocked_antibot +6) и корректного ответа API" >&2
  echo "  accepted: before=$accepted_before after=$accepted_after" >&2
  echo "  blocked_antibot: before=$blocked_before after=$blocked_after" >&2
  echo "  последний ответ ${TRENDING_URL}: ${last_trending:-<пусто>}" >&2
  echo "  последние строки ${METRICS_URL}:" >&2
  { curl -fsS --max-time 2 "$METRICS_URL" 2>/dev/null || true; } |
    awk '/^trending_events_processed_total/ { lines[++n] = $0 } END { for (i = (n > 5 ? n - 4 : 1); i <= n; i++) print lines[i] }' >&2
} >&2

exit 1
