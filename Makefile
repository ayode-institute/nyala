.PHONY: build test vet fmt check install

build:
	go build -trimpath -o bin/nyala ./cmd/nyala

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

install:
	./install.sh
