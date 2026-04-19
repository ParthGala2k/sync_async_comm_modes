.PHONY: proto proto-lint help

# All tool binaries live in ./bin/ — nothing is installed globally.
# protoc-gen-go and protoc-gen-go-grpc: GOBIN=./bin go install ...
# buf: downloaded directly to ./bin/buf.exe
BUF := $(CURDIR)/bin/buf.exe

# PATH must include ./bin/ so buf can find the protoc-gen-go plugins it invokes.
TOOL_PATH := $(CURDIR)/bin

help:
	@echo "Available targets:"
	@echo "  proto       Generate Go code from .proto files"
	@echo "  proto-lint  Lint .proto files for style issues"

# buf generate reads common/buf.gen.yaml and compiles all .proto files
# under common/proto/, writing Go output to common/gen/.
proto:
	cd common && PATH="$(TOOL_PATH):$$PATH" $(BUF) generate proto

proto-lint:
	cd common && $(BUF) lint proto
