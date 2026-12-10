BINARY := tunnelclient
PKGS := ./...

.PHONY: build test vet fmt clean

build:
	go build -o $(BINARY) ./cmd/tunnelclient

test:
	go test $(PKGS) -race

vet:
	go vet $(PKGS)

fmt:
	gofmt -w .

clean:
	rm -f $(BINARY)
