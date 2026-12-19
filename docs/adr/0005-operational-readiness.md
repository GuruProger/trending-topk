# ADR-0005: Эксплуатационная готовность — internal-listener, mTLS, rate limiting, schema registry, Alertmanager и Helm

- **Статус:** принято
- **Дата:** 2026-12-19
- **Контекст:** P0/P1 укрепили горячий путь и горизонтальное масштабирование.
  Для эксплуатации оставались открытыми: `/internal/top` на публичном порту,
  отсутствие TLS/mTLS между репликами, неограниченный HTTP-поток, отсутствие
  `/ready`, уведомлений Alertmanager, контракта схемы события и Kubernetes-манифестов.

## Решения

### 1. Отдельный internal-listener и изоляция `/internal/top`

- Публичный порт `SERVER_PORT` (`8080`) обслуживает `/api/v1/trending`,
  `/api/v1/stoplist*`, `/health`, `/ready`, `/metrics`, `/openapi.yaml`,
  `pprof` (при включении). `/internal/top` на публичном порту возвращает `404`.
- Внутренний listener слушает `INTERNAL_PORT` (`8081` по умолчанию; пустое
  значение выключает его) и обслуживает только `/internal/top` (с
  `INTERNAL_TOKEN`, если задан) и `/health`. Порт должен отличаться от
  `SERVER_PORT`; listener стартует до consumer'а, ошибка `Listen` закрывает
  публичный listener и завершает запуск.
- `cmd/server/internal_listener.go` собирает TLS-конфиг (`MinVersion: TLS 1.2`):
  `INTERNAL_TLS_CERT_FILE` и `INTERNAL_TLS_KEY_FILE` должны задаваться парой;
  `INTERNAL_TLS_CA_FILE` включает mTLS (`RequireAndVerifyClientCert`). Тот же
  сертификат/ключ/CA используются HTTP-клиентом Merger для запросов к пирам
  (клиентский сертификат для mTLS, RootCAs для проверки сертификата пира).
  Файлы читаются при старте; горячей перезагрузки сертификатов нет.
- В compose внутренний порт публикуется как `8081` (кластер: `18082`, `18083`);
  `PEER_URLS` указывают на `:8081` пиров.

### 2. Readiness и Kubernetes probes

- `GET /ready` (публичный порт) вызывает проверку готовности хранилища: для
  Redis-режима — `PING` с таймаутом 2s; локальный режим всегда готов. При ошибке
  возвращается `503` JSON `{"error":"Not ready"}`, иначе `200 OK`.
- `/health` остаётся liveness-пробой и не зависит от Redis. Helm-чарт задаёт
  `startupProbe` (`/health`), `livenessProbe` (`/health`) и `readinessProbe`
  (`/ready`) на публичном порту, а также anti-affinity, ресурсы, securityContext
  и Prometheus-аннотации.

### 3. Rate limiting публичного API

- `API_RATE_LIMIT_RPS` (`0` по умолчанию — выключено), `API_RATE_LIMIT_BURST`
  (`200`), `API_RATE_LIMIT_MAX_CLIENTS` (`10000`).
- In-memory token bucket на клиента для путей с префиксом `/api/v1/`; ключ —
  Bearer-токен, если он передан, иначе IP из `RemoteAddr`. `/health`, `/ready`,
  `/metrics`, `/openapi.yaml` не лимитируются. При исчерпании токенов — `429`
  JSON, `Retry-After` (если > 0) и метрика
  `trending_api_rate_limited_requests_total`.
- При достижении `MaxClients` вытесняются клиенты, неактивные дольше 10 минут;
  если места всё ещё нет, новый клиент временно получает `429`.

### 4. Schema registry события

- В `schemas/` лежит версионированный контракт `search_event.v1.json` (JSON
  Schema draft 2020-12) и манифест `registry.json` (subject
  `search_events-value`, версия 1, формат, файл, compatibility `BACKWARD`).
- Go-пакет `schemas` встраивает файлы в бинарник и предоставляет
  `LoadRegistry`, `SearchEventSchemaV1`, `RegistryJSON` и
  `ValidateSearchEvent`. Продюсер валидирует payload до записи в Kafka.
- Канонический контракт строже рантайм-нормализации consumer'а: обязательные
  `query` (1..256 символов), `timestamp` (целое `>= 1`), `user_id`
  (строка до 256 символов, пустая допустима), опциональный `event_id`;
  неизвестные поля запрещены. Consumer по-прежнему принимает старые сообщения
  (нормализует `timestamp <= 0`, допускает отсутствие `user_id`) и отправляет
  невалидные в DLQ. Отдельного сервера registry/Confluent Schema Registry нет:
  манифест и JSON Schema — источник контракта в репозитории.

### 5. Alertmanager и Helm

- `monitoring/prometheus.yml` направляет алерты в `alertmanager:9093`;
  `docker-compose.yml` поднимает сервис `alertmanager`
  (`prom/alertmanager`, конфиг `monitoring/alertmanager.yml`, volume
  `alertmanager_data`, healthcheck). По умолчанию receiver `"null"` (no-op);
  маршруты и интеграции Telegram/Slack приведены закомментированными примерами.
- Helm-чарт `deploy/helm/trending-topk` описывает Deployment, Service (порты
  `8080`/`8081`), ConfigMap, опциональный Secret, `startupProbe`/liveness/
  readiness, `internalTLS` (Secret с `tls.crt`/`tls.key`/`ca.crt` монтируется в
  под) и `peerUrls`. `REPLICA_ID` в ConfigMap не задаётся — используется
  hostname пода, уникальный для каждой реплики.

## Последствия и ограничения

- Rate limiter локальный для реплики и сбрасывается при рестарте; в кластере
  общий лимит не обеспечивается. Ключ по IP может объединять клиентов за NAT,
  ключ по Bearer-токену разделяет токены; отдельного per-route лимита и
  распределённого хранилища счётчиков нет.
- `/ready` проверяет только доступность Redis (если он настроен) и не проверяет
  назначение партиций Kafka consumer'ом; при недоступном Kafka под может
  оставаться ready, а lag расти.
- mTLS использует один CA для клиентских сертификатов internal-listener и
  проверки серверных сертификатов пиров; разные CA требуют отдельных файлов и
  доработки конфигурации. Сертификаты не перезагружаются без рестарта.
- Internal-listener отдаёт `/health`, но не `/ready`; при `INTERNAL_PORT=""`
  внутренний listener выключен вместе с `/internal/top`.
- Alertmanager без настроенного receiver не отправляет уведомления; пример
  Telegram/Slack требует реальных секретов и маршрутов. TLS/аутентификация
  Alertmanager и Prometheus не входят в compose-конфиг.
- Schema registry не проверяет обратную совместимость автоматически (policy
  `BACKWARD` задекларирована в манифесте); `ValidateSearchEvent` принимает
  только десятичную целочисленную запись timestamp и считает длину query в
  символах Unicode, тогда как consumer ограничивает длину в байтах.
- Helm-чарт не включает Prometheus/Alertmanager, PDB, NetworkPolicy,
  service discovery пиров и StatefulSet; PVC для `/data` не создаётся
  (используется `emptyDir`).
