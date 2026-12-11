.PHONY: deps test build run

deps:
	go get github.com/amrakk/zcago@latest
	go mod tidy

test:
	go test -v ./...

build:
	CGO_ENABLED=0 go build -ldflags="-s -w" -o zalo-sniper .

run:
	go run . -config config.json
