GATEWAY := gateway
PYTHON ?= python3
NODE ?= node
PHP ?= php

.PHONY: build test test-all test-clients test-go-client test-node-client test-python-client test-ops test-php vet fmt lint run up down logs ps smoke clean help loadtest

help: ## show the list of targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-10s %s\n", $$1, $$2}'

build: ## build the gateway binary
	cd $(GATEWAY) && CGO_ENABLED=0 go build -ldflags='-s -w' -o logden .

test: ## unit tests with the race detector
	cd $(GATEWAY) && go test -race ./...

test-all: test test-clients test-ops test-php ## gateway, clients, operations and PHP example tests

test-php: ## PHP handler checks with framework doubles (no Composer needed)
	$(PHP) examples/tests/handler_test.php

test-ops: ## backup and smoke script tests with fake Docker/curl commands
	$(PYTHON) -m unittest discover -s deploy -p 'test_*.py'

test-clients: test-go-client test-node-client test-python-client ## all three client test suites

test-go-client: ## Go client tests with the race detector
	cd clients/go && go test -race ./...

test-node-client: ## Node client tests
	$(NODE) --test clients/node/logden.test.mjs

test-python-client: ## Python client tests
	cd clients/python && $(PYTHON) -m unittest test_logden_client

vet: ## go vet
	cd $(GATEWAY) && go vet ./...

fmt: ## formatting
	cd $(GATEWAY) && gofmt -w .

lint: ## vet + staticcheck
# Same pin as .github/workflows/ci.yml. On @latest a local `make lint` and CI can
# run different analyzer versions, so the check that gates the merge is not the
# check the author ran; bump both in one commit.
	cd $(GATEWAY) && go vet ./... && go run honnef.co/go/tools/cmd/staticcheck@v0.7.0 ./...

run: ## run the gateway locally (needs ClickHouse and LOG_TOKEN)
	cd $(GATEWAY) && go run .

up: ## bring the stack up in docker
	docker compose up -d --build

down: ## stop the stack
	docker compose down

logs: ## stack logs
	docker compose logs -f --tail=100

ps: ## container status
	docker compose ps

smoke: ## send a test log
	LOG_TOKEN=$${LOG_TOKEN:-test_shared_token_change_me} bash examples/curl.sh

loadtest: ## load test (needs a running stack + LOG_TOKEN)
	cd tools/loadtest && go run . -token $${LOG_TOKEN:?set LOG_TOKEN}

clean: ## remove build artifacts
	rm -f $(GATEWAY)/logden $(GATEWAY)/coverage.out
