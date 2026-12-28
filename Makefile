SHELL := /bin/bash
DC := docker compose -p zizuh-portfolio
.DEFAULT_GOAL := demo
.PHONY: demo demo-db verify-db

demo:
	cargo run --locked --quiet -p zizuh-api -- --demo

demo-db:
	bash scripts/portfolio.sh demo

verify-db:
	bash scripts/portfolio.sh test

# Connection roles (DOLA-60). Three identities, least-privilege:
#   DATABASE_URL            owner/bootstrap (zizuh) — DDL/migrations + role
#                           bootstrap only; also the seed identity in tests.
#   APP_DATABASE_URL        dola_app_login — what the order/delivery/settlement
#                           services connect as (no kyc_pii, append-only audit).
#   COMPLIANCE_DATABASE_URL dola_compliance_login — the compliance/PII worker.
# The login-role passwords here are dev-only (same posture as zizuh:zizuh);
# production injects them from the secret store (see scripts/login_roles.sql).
DATABASE_URL ?= postgres://zizuh:zizuh@127.0.0.1:5432/zizuh_trading
APP_DATABASE_URL ?= postgres://dola_app_login:dola_app@127.0.0.1:5432/zizuh_trading
COMPLIANCE_DATABASE_URL ?= postgres://dola_compliance_login:dola_compliance@127.0.0.1:5432/zizuh_trading

.PHONY: setup destroy migrate login-roles fmt clippy test test-it run-api run-executor run-settler run-outbox run-reconciler

setup: ## Start infra (Postgres + RabbitMQ + Redis), run migrations, bootstrap login roles
	$(DC) up -d
	@echo "waiting for postgres health..." && sleep 6
	$(MAKE) migrate
	$(MAKE) login-roles

destroy: ## Tear down infra and volumes
	$(DC) down -v

migrate: ## Apply SQL migrations (forward-only) as the owner role
	@set -e; for f in migrations/*.sql; do echo "applying $$f"; psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -f $$f; done

login-roles: ## Create/refresh the non-superuser service LOGIN roles (run as owner, after migrate)
	psql "$(DATABASE_URL)" -v ON_ERROR_STOP=1 -f scripts/login_roles.sql

fmt:
	cargo fmt

clippy:
	cargo clippy --all-targets -- -D warnings

test: ## Run unit tests (DB-backed integration tests skip without DATABASE_URL)
	cargo test

test-it: ## Run integration tests against the docker-compose Postgres (incl. login-role RBAC)
	DATABASE_URL="$(DATABASE_URL)" \
	APP_DATABASE_URL="$(APP_DATABASE_URL)" \
	COMPLIANCE_DATABASE_URL="$(COMPLIANCE_DATABASE_URL)" \
	cargo test -- --test-threads=1

# App services connect as the non-superuser dola_app login role (DOLA-60), not
# the owner. The compliance/PII worker (future) uses COMPLIANCE_DATABASE_URL.
run-api:
	DATABASE_URL="$(APP_DATABASE_URL)" cargo run -p zizuh-api

run-executor:
	DATABASE_URL="$(APP_DATABASE_URL)" cargo run -p zizuh-executor

run-settler:
	DATABASE_URL="$(APP_DATABASE_URL)" cargo run -p zizuh-settler

run-outbox:
	DATABASE_URL="$(APP_DATABASE_URL)" cargo run -p zizuh-outbox-relay

run-reconciler:
	DATABASE_URL="$(APP_DATABASE_URL)" cargo run -p zizuh-reconciler
