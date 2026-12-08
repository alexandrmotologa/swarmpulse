.PHONY: build test bench vet fmt clean run-cockpit

BINARY := swarmpulse

build:
	go build -ldflags="-s -w" -o $(BINARY) ./cmd/swarmpulse

test:
	go test -race -v ./...

bench:
	go test -bench=. -benchmem ./...

vet:
	go vet ./...

fmt:
	gofmt -s -w cmd pkg test

run-cockpit:
	go run ./cmd/swarmpulse cockpit --port 8585 --trace ./examples/traces/pingpong_coder_reviewer.json

clean:
	rm -f $(BINARY) $(BINARY).exe coverage.out
