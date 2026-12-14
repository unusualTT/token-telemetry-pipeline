.PHONY: build test race lint bench run run-null loadgen compose-up compose-down

build:
	go build -o bin/ ./cmd/...

test:
	go test ./...

race:
	go test -race ./...

lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "gofmt needed" && exit 1)

bench:
	go test -run=^$$ -bench=. -benchmem ./internal/...

run: build
	./bin/ingestd -sink=stdout

run-null: build
	./bin/ingestd -sink=null

loadgen: build
	./bin/loadgen -rate=5000 -spike=tokens -spike-at=35s -duration=45s

compose-up:
	docker compose up -d --build

compose-down:
	docker compose down -v
