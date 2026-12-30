.PHONY: gen-proto-docs build-client-gateway version test test-functional test-integration test-e2e demo-seed demo-clean migrate

# Release version stamped into binaries via ldflags (internal/version).
# Falls back to the short commit hash between tags, with a -dirty suffix.
VERSION ?= $(shell git describe --tags --always --dirty)
VERSION_LDFLAGS := -X github.com/magomed-gadzhiev/msgswitch/internal/version.Version=$(VERSION)

# ─── Test-launch seam (architecture review, candidate 5) ────────────────────
# The make targets own provisioning: build tags, env, and the host ports of
# the local deployments compose stand. Preconditions: the stand is up
# (docker compose -f deployments/docker-compose.yml up -d) and
# deployments/.env exists.

DEPLOYMENTS_ENV := deployments/.env
POSTGRES_PASSWORD ?= $(shell grep -E '^POSTGRES_PASSWORD=' $(DEPLOYMENTS_ENV) | cut -d= -f2)
REDIS_PASSWORD   ?= $(shell grep -E '^REDIS_PASSWORD=' $(DEPLOYMENTS_ENV) | cut -d= -f2)

# One DSN convention across integration tests (postgres:// URL).
TEST_DATABASE_URL ?= postgres://smpp:$(POSTGRES_PASSWORD)@127.0.0.1:5432/smpp_db?sslmode=disable&default_query_exec_mode=simple_protocol
TEST_PORTAL_URL   ?= http://127.0.0.1:8082
TEST_REDIS_URL    ?= redis://:$(REDIS_PASSWORD)@127.0.0.1:6379/0

gen-proto-docs:
	bash scripts/gen-proto-docs.sh

# Apply pending database migrations against the running compose stack.
# Preconditions: the stand is up (at least postgres) and deployments/.env
# exists. Override with COMPOSE_PROJECT / ENV_FILE / DATABASE_URL —
# see scripts/migrate.sh.
migrate:
	bash scripts/migrate.sh up

build-client-gateway:
	go build -ldflags "$(VERSION_LDFLAGS)" ./cmd/client-gateway/...

version:
	@echo $(VERSION)

test:
	go test ./... 2>&1

test-functional:
	TEST_DB_HOST=127.0.0.1 TEST_DB_PORT=5432 TEST_DB_USER=smpp \
	TEST_DB_PASSWORD=$(POSTGRES_PASSWORD) TEST_DB_NAME=smpp_db \
	TEST_REDIS_ADDR=127.0.0.1:6379 \
	go test -tags functional ./test/functional/...

test-integration:
	TEST_DATABASE_URL='$(TEST_DATABASE_URL)' \
	TEST_REDIS_URL='$(TEST_REDIS_URL)' \
	TEST_PORTAL_URL='$(TEST_PORTAL_URL)' \
	go test -tags integration ./test/integration/...

test-e2e:
	cd e2e && npm ci && npx playwright test

# Демо-данные на локальном стенде. Требует явной цели: SMS_DEMO_TARGET=demo
# (отдельный disposable-проект sms-demo) или =stand (классический стенд;
# ВНИМАНИЕ: demo_seed перезаписывает пароль portal-admin —
# см. docs/legacy/ru/test/load/README.md).
demo-seed:
	bash scripts/demo-seed.sh

demo-clean:
	bash scripts/demo-seed.sh --clean

# Одноразовый демо-стенд «оценщика»: отдельный compose-проект sms-demo со
# своими томами/портами (28080-28083), не трогает основной стенд.
# Первый запуск: postgres -> миграции -> демо-фикстуры -> весь стек.
demo-up:
	bash scripts/demo-up.sh

demo-down:
	bash scripts/demo-down.sh
