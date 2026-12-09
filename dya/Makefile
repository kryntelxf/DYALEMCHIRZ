.PHONY: build build-controller build-cli test clean

BIN_DIR := bin

build: build-controller build-cli

build-controller:
	mkdir -p $(BIN_DIR)
	go build -v -o $(BIN_DIR)/dya-controller ./cmd/dya-controller

build-cli:
	mkdir -p $(BIN_DIR)
	go build -v -o $(BIN_DIR)/dya-cli ./cmd/dya-cli

test:
	go test -v ./...

clean:
	rm -rf $(BIN_DIR)
