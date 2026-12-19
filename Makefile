SHELL := /bin/sh

GO ?= go
GOLANGCI_LINT_VERSION ?= v2.16.0
LOADTEST_URL ?= http://localhost:8080/api/v1/trending?limit=10
LOADTEST_DURATION ?= 30s
LOADTEST_CONCURRENCY ?= 50
LOADGEN_DURATION ?= 30s
LOADGEN_RATE ?= 500
LOADGEN_TOPIC ?= search_events

.DEFAULT_GOAL := help

.PHONY: help build run producer test test-race bench test-fuzz lint fmt fmt-check ci docker-up docker-down cluster-up cluster-down demo loadgen loadtest test-integration smoke clean

help: ## Показать доступные команды
	@awk 'BEGIN {FS = ":.*## "}; /^[a-zA-Z0-9_-]+:.*## / {printf "  %-16s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Собрать бинарники server, producer, loadtest и loadgen в bin/
	@mkdir -p bin
	$(GO) build -o bin/server ./cmd/server
	$(GO) build -o bin/producer ./cmd/producer
	$(GO) build -o bin/loadtest ./cmd/loadtest
	$(GO) build -o bin/loadgen ./cmd/loadgen

run: ## Запустить сервер локально
	$(GO) run ./cmd/server

producer: ## Запустить демо-продюсер локально
	$(GO) run ./cmd/producer

test: ## Запустить unit-тесты
	$(GO) test ./...

test-race: ## Запустить тесты с race detector и покрытием
	$(GO) test ./... -race -count=1 -cover

bench: ## Запустить бенчмарки storage и consumer
	$(GO) test -run='^$$' -bench=. -benchmem ./internal/storage/... ./internal/consumer/...

test-fuzz: ## Короткий fuzz-прогон инвариантов окна и consumer
	$(GO) test ./internal/storage -run='^$$' -fuzz=FuzzRingBufferInvariants -fuzztime=5s
	$(GO) test ./internal/consumer -run='^$$' -fuzz=FuzzHandleMessageRaw -fuzztime=5s
	$(GO) test ./internal/consumer -run='^$$' -fuzz=FuzzHandleMessageNormalized -fuzztime=5s

fmt: ## Форматировать Go-код
	$(GO) fmt ./...

fmt-check: ## Проверить форматирование без изменений
	@test -z "$$(gofmt -l .)" || { echo "Файлы не отформатированы:"; gofmt -l .; exit 1; }

lint: ## Запустить golangci-lint
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run; \
	else \
		$(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run; \
	fi

ci: fmt-check lint test-race build ## Полная локальная проверка как в CI

docker-up: ## Поднять весь стек в Docker
	docker compose up -d --build

docker-down: ## Остановить Docker-стек
	docker compose down

cluster-up: ## Поднять 2 реплики app-a/app-b + Kafka(4 partitions) + Redis
	docker compose -f docker-compose.yml -f docker-compose.cluster.yml up -d --build kafka kafka-init redis app-a app-b

cluster-down: ## Остановить cluster-стек и удалить volumes
	docker compose -f docker-compose.yml -f docker-compose.cluster.yml down -v

demo: ## Отправить демо-события в Kafka
	docker compose --profile demo run --rm producer

loadgen: ## Нагрузочный генератор событий в Kafka (rate/duplicates/poison)
	$(GO) run ./cmd/loadgen \
		-brokers "$${KAFKA_BROKERS:-localhost:9092}" \
		-topic "$(LOADGEN_TOPIC)" \
		-duration "$(LOADGEN_DURATION)" \
		-rate "$(LOADGEN_RATE)"

loadtest: ## Нагрузочный тест API
	$(GO) run ./cmd/loadtest \
		-url "$(LOADTEST_URL)" \
		-duration "$(LOADTEST_DURATION)" \
		-concurrency "$(LOADTEST_CONCURRENCY)"

test-integration: ## Интеграционный тест Kafka -> consumer -> API (нужен запущенный compose)
	$(GO) test -tags=integration -count=1 -v ./internal/integration

smoke: ## Smoke-проверка стека: демо-продюсер + метрики + API
	bash scripts/smoke.sh

clean: ## Удалить собранные бинарники
	rm -rf bin
