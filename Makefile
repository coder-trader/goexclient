BINARY_DIR := bin
PROTO_DIR  := proto
GEN_DIR    := gen/go

.PHONY: all build proto execution clean test test-verbose test-coverage deps

all: proto build

build: execution

deps:
	@echo "Installing Go dependencies..."
	go mod download
	go get google.golang.org/protobuf/cmd/protoc-gen-go
	go mod tidy
	@echo "Dependencies installed!"

proto:
	@echo "Creating output directory..."
	@mkdir -p $(GEN_DIR)
	@echo "Generating protobuf code..."
	protoc \
		--proto_path=$(PROTO_DIR) \
		--go_out=$(GEN_DIR) \
		--go_opt=paths=source_relative \
		$(PROTO_DIR)/*.proto
	@echo "Protobuf generation complete!"

clean:
	@echo "Cleaning generated files..."
	@rm -rf $(GEN_DIR)
	@rm -rf $(BINARY_DIR)
	@echo "Clean complete!"
