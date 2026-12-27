GO ?= $(HOME)/.local/go/bin/go
export CGO_ENABLED=0

.PHONY: run build test sim vet tidy
build:
	$(GO) build -o server ./cmd/server

run:
	set -a; [ -f .env ] && . ./.env; set +a; $(GO) run ./cmd/server

vet:
	$(GO) vet ./...

test:
	set -a; [ -f .env ] && . ./.env; set +a; \
	TEST_DATABASE_URL=$$DATABASE_URL TEST_REDIS_URL=$$REDIS_URL $(GO) test ./... -v -count=1 -timeout 300s

sim:
	$(GO) run ./cmd/simulator -base $${BASE:-http://localhost:8080} -orders 300 -riders 100 -duration 2m

tidy:
	$(GO) mod tidy
