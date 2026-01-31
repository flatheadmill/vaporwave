.PHONY: build clean test docker

build:
	go build -o bin/vaporwave cmd/vaporwave/main.go

clean:
	rm -f bin/vaporwave

test:
	go test ./...

docker:
	docker build -t vaporwave:latest .

run:
	NEON_EDITION=charlie PORT=3000 go run cmd/vaporwave/main.go