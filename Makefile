.PHONY: build server demo test

build:
	go build -o bin/natsplay ./cmd/natsplay

server: build
	./bin/natsplay server

demo: build
	./bin/natsplay demo --embedded all

test:
	go vet ./...
	go test -race ./...
