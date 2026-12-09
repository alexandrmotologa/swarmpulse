.PHONY: build build-demo test bench vet fmt clean run-cockpit

BINARY := swarmpulse

build:
	go build -ldflags="-s -w" -o $(BINARY) ./cmd/swarmpulse

build-demo:
	mkdir -p dist-demo/demo_runs
	cp pkg/cockpit/web/index.html pkg/cockpit/web/app.js pkg/cockpit/web/style.css dist-demo/
	printf '{"mode":"demo"}\n' > dist-demo/env.json
	go run ./cmd/swarmpulse export-demo --out dist-demo/demo_runs
	GOOS=js GOARCH=wasm go build -ldflags="-s -w" -o dist-demo/swarmpulse.wasm ./cmd/swarmpulse-wasm
	@GOROOT=$$(go env GOROOT); \
	if [ -f "$$GOROOT/lib/wasm/wasm_exec.js" ]; then \
		cp "$$GOROOT/lib/wasm/wasm_exec.js" dist-demo/wasm_exec.js; \
	else \
		cp "$$GOROOT/misc/wasm/wasm_exec.js" dist-demo/wasm_exec.js; \
	fi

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
