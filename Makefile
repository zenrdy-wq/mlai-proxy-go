BINARY := bin/mlai-proxy

.PHONY: build test race bench clean

build:
	@mkdir -p bin
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(BINARY) ./cmd/mlai-proxy

test:
	go test -v ./...

race:
	go test -race -count=1 ./...

bench:
	go test -bench=. -benchmem ./...

clean:
	rm -rf bin
