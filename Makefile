.PHONY: build test tidy docker-up docker-down clean

GO     = /opt/homebrew/bin/go
BINARY = dkv-server

build:
	$(GO) build -o bin/$(BINARY) ./cmd/server

test:
	$(GO) test -v -timeout 60s ./...

tidy:
	$(GO) mod tidy

docker-up:
	docker compose -f deployments/docker-compose.yml up --build -d

docker-down:
	docker compose -f deployments/docker-compose.yml down -v

clean:
	rm -rf bin/
