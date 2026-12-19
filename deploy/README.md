# Deploy

Операционные артефакты для `trending-topk`: Helm-чарт, конфигурация
Prometheus/Alertmanager и compose-сервис Alertmanager. Go-код и `Dockerfile`
здесь не меняются.

## Helm-чарт

Чарт: `deploy/helm/trending-topk` (образ собирается из корневого `Dockerfile`,
приложение слушает публичный `SERVER_PORT=8080`, внутренний listener —
`INTERNAL_PORT=8081`).

```bash
# Посмотреть отрендеренные манифесты
helm template trending-topk deploy/helm/trending-topk

# Установка/обновление в Kubernetes
helm upgrade --install trending-topk deploy/helm/trending-topk \
  --namespace trending --create-namespace \
  --set image.repository=registry.example.com/trending-topk \
  --set image.tag=1.0.0 \
  --set env.KAFKA_BROKERS=kafka:9092 \
  --set env.REDIS_URL=redis://redis:6379/0
```

По умолчанию:

- `replicaCount: 2`, `podAntiAffinity` типа `preferred` (можно `required`).
- Service типа `ClusterIP` с портами `8080` (`http`) и `8081` (`internal`);
  внутренний порт отключается через `service.internal.enabled=false` (тогда
  задайте `env.INTERNAL_PORT=""`).
- Пробы: `startupProbe` — `GET /health` (даёт до 60с на старт consumer'а),
  `livenessProbe` — `GET /health` на `8080`, `readinessProbe` — `GET /ready`
  на `8080` (возвращает `503`, если недоступен Redis стоп-листа).
- Несекретные env (`KAFKA_*`, `STORAGE_*`, `REDIS_URL`, `OTEL_*`, таймауты,
  логи, `API_RATE_LIMIT_*`, `STORAGE_SNAPSHOT_*`) рендерятся в ConfigMap из
  `env:`. `PEER_URLS` собирается из списка `peerUrls` и должен указывать на
  внутренний порт (`:8081`) или HTTPS-вариант при включённом `internalTLS`:
  ```bash
  --set 'peerUrls={http://trending-topk-0.trending-topk:8081,http://trending-topk-1.trending-topk:8081}'
  ```
- `REPLICA_ID` намеренно не задаётся в ConfigMap: приложение берёт hostname
  пода, поэтому каждая реплика пишет снапшот окна в свой ключ Redis
  (`<prefix>:window:<pod-name>`).
- `/data` монтируется как `emptyDir` для `STORAGE_STOPLIST_FILE=/data/stoplist.json`.
- Prometheus-аннотации на поде: `prometheus.io/scrape="true"`,
  `prometheus.io/port="8080"`, `prometheus.io/path="/metrics"`.
- Ресурсы и securityContext (`runAsNonRoot`, `readOnlyRootFilesystem`, drop ALL)
  заданы в `values.yaml`.
- Rate limiting по умолчанию выключен (`API_RATE_LIMIT_RPS="0"`); включение:
  `--set env.API_RATE_LIMIT_RPS=50 --set env.API_RATE_LIMIT_BURST=200`.

### Секреты

Чарт умеет либо создать Secret из значений, либо использовать существующий:

```bash
# Вариант 1: чарт создаёт Secret (API_TOKEN, API_READ_TOKEN, INTERNAL_TOKEN)
helm upgrade --install trending-topk deploy/helm/trending-topk \
  --set secrets.create=true \
  --set secrets.apiToken=... \
  --set secrets.apiReadToken=... \
  --set secrets.internalToken=...

# Вариант 2: заранее созданный Secret
kubectl create secret generic trending-topk-tokens \
  --from-literal=API_TOKEN=... \
  --from-literal=API_READ_TOKEN=... \
  --from-literal=INTERNAL_TOKEN=...
helm upgrade --install trending-topk deploy/helm/trending-topk \
  --set secrets.existingSecret=trending-topk-tokens
```

Пустые значения не попадают в Secret; без `secrets.create`/`existingSecret`
сервис стартует без токенов (как в docker-compose по умолчанию).

### Внутренний listener: TLS и mTLS

`/internal/top` вынесен на отдельный порт `INTERNAL_PORT=8081`; публичный
порт `8080` отдаёт на `/internal/top` `404`. Для шифрования и mTLS между
репликами создайте Secret с ключами `tls.crt`, `tls.key` (и `ca.crt` для mTLS)
и включите:

```bash
kubectl create secret generic trending-topk-internal-tls \
  --from-file=tls.crt=server.crt \
  --from-file=tls.key=server.key \
  --from-file=ca.crt=ca.crt

helm upgrade --install trending-topk deploy/helm/trending-topk \
  --set internalTLS.enabled=true \
  --set internalTLS.existingSecret=trending-topk-internal-tls \
  --set internalTLS.mtls.enabled=true \
  --set 'peerUrls={https://trending-topk-0.trending-topk:8081,https://trending-topk-1.trending-topk:8081}'
```

Чарт монтирует Secret в `/etc/trending-topk/tls` и выставляет
`INTERNAL_TLS_CERT_FILE`, `INTERNAL_TLS_KEY_FILE` и (при `mtls.enabled`)
`INTERNAL_TLS_CA_FILE`. Один и тот же CA используется для проверки
клиентских сертификатов на internal-listener и серверных сертификатов пиров;
если нужны разные CA, задайте пути через `extraEnv` и смонтируйте секреты
самостоятельно. Для `https://` в `peerUrls` сертификат пира должен содержать
SAN с DNS-именем пода/сервиса.

## Prometheus и Alertmanager

- `monitoring/prometheus.yml`: scrape job `trending-service` и
  `alerting.alertmanagers` с таргетом `alertmanager:9093`; `rule_files` —
  `/etc/prometheus/alerts.yml` (15 правил).
- `monitoring/alertmanager.yml`: дефолтный receiver `"null"` (no-op),
  `group_by: [alertname]`, `group_wait: 30s`, `group_interval: 5m`,
  `repeat_interval: 4h`. Закомментированы примеры маршрутов и интеграций
  Telegram/Slack — раскомментируйте маршрут и соответствующий receiver.
- `docker-compose.yml` поднимает сервис `alertmanager`
  (`prom/alertmanager`, порт `9093`, конфиг
  `./monitoring/alertmanager.yml:/etc/alertmanager/alertmanager.yml:ro`,
  volume `alertmanager_data`). В кластерном override и CI проверяются
  конфиги Prometheus и Alertmanager.

Локальная проверка конфигурации:

```bash
docker compose config --quiet
docker run --rm --entrypoint /bin/promtool \
  -v "$PWD/monitoring:/etc/prometheus:ro" \
  prom/prometheus:v3.13.2@sha256:508729e0e2d18e11fd742a5a5ca70e557b940a93948c3c95fd0123a6fd538b69 \
  check config /etc/prometheus/prometheus.yml
docker run --rm --entrypoint /bin/amtool \
  -v "$PWD/monitoring/alertmanager.yml:/etc/alertmanager/alertmanager.yml:ro" \
  prom/alertmanager@sha256:4e3d029e69c7f61dd53a2b31a3dc427a2b81736cffca185c0854075e07969e36 \
  check-config /etc/alertmanager/alertmanager.yml
helm lint deploy/helm/trending-topk
helm template trending-topk deploy/helm/trending-topk
```
