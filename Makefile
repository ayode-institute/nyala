.PHONY: build test vet fmt check

build:
	go build ./...

test:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -l .

check:
	bash tests/check_headers.sh
	gofmt -l . | (! grep .)
	go vet ./...
	go test -race ./...
