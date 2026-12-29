# Standalone Go runtime. Python is only used for development comparisons.
GO ?= go
PYTHON ?= python3
CURRENT := $(shell sed -n 's/^const version = "\(.*\)"/\1/p' cmd/infinitum/version.go)
GOFLAGS_BUILD = -trimpath -buildvcs=false -ldflags="-s -w"

.PHONY: go-build go-linux go-test go-parity go-check

go-build:
	CGO_ENABLED=0 $(GO) build $(GOFLAGS_BUILD) -o build/infinitum$(shell $(GO) env GOEXE) ./cmd/infinitum

# Cross-compilation uses only Go. Package assembly uses GNU tar and zip on Linux.
.PHONY: build build-all go-darwin go-windows release-bump release-package
build: go-build
build-all: go-linux go-darwin go-windows

go-darwin:
	CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 $(GO) build $(GOFLAGS_BUILD) -o build/darwin-amd64/infinitum ./cmd/infinitum
	CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 $(GO) build $(GOFLAGS_BUILD) -o build/darwin-arm64/infinitum ./cmd/infinitum

go-windows:
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 $(GO) build $(GOFLAGS_BUILD) -o build/windows-amd64/infinitum.exe ./cmd/infinitum
	CGO_ENABLED=0 GOOS=windows GOARCH=arm64 $(GO) build $(GOFLAGS_BUILD) -o build/windows-arm64/infinitum.exe ./cmd/infinitum

go-linux:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build $(GOFLAGS_BUILD) -o build/linux-amd64/infinitum ./cmd/infinitum
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO) build $(GOFLAGS_BUILD) -o build/linux-arm64/infinitum ./cmd/infinitum

go-test:
	$(GO) mod verify
	CGO_ENABLED=0 $(GO) vet ./...
	CGO_ENABLED=0 $(GO) test -count=1 ./...

go-parity: go-build
	$(PYTHON) -m parity.reference
	$(PYTHON) -m parity.initialize --binary build/infinitum
	$(PYTHON) -m parity.migration --binary build/infinitum
	$(PYTHON) -m parity.handoff --binary build/infinitum
	$(PYTHON) -m parity.admin --binary build/infinitum
	$(PYTHON) -m parity.startup --binary build/infinitum
	$(PYTHON) -m parity.corpus --both-tokenizers
	$(PYTHON) -m parity.edges --both-tokenizers
	$(PYTHON) -m parity.http_contract --binary build/infinitum
	$(PYTHON) -m parity.db_diff --binary build/infinitum
	$(PYTHON) -m parity.record --binary build/infinitum --both-tokenizers
	$(PYTHON) -m parity.jobs --binary build/infinitum
	$(PYTHON) -m parity.learning --binary build/infinitum
	$(PYTHON) -m parity.evolution --binary build/infinitum
	$(PYTHON) -m parity.topic_reuse --binary build/infinitum
	$(PYTHON) -m parity.conflicts --binary build/infinitum
	$(PYTHON) -m parity.summaries --binary build/infinitum
	$(PYTHON) -m parity.lifecycle --binary build/infinitum
	$(PYTHON) -m parity.consolidation --binary build/infinitum

go-check: go-test go-parity go-linux

.PHONY: go-dist go-package-check go-image-context go-image-check

BUMP ?= patch
export BUMP VERSION
release-bump:
	$(GO) run ./internal/release prepare --bump="$$BUMP" --version="$$VERSION"

release-package: go-dist
go-dist: build-all
	sh scripts/package-go.sh "$(CURRENT)"

go-package-check: go-dist
	sh scripts/test-go-archive.sh "$(CURRENT)"

go-image-context: go-linux
	install -Dm755 build/linux-amd64/infinitum build/go-image/linux-amd64/infinitum
	install -Dm755 build/linux-arm64/infinitum build/go-image/linux-arm64/infinitum

go-image-check: go-image-context
	sh scripts/test-go-image.sh amd64 "$(CURRENT)"
	sh scripts/test-go-image.sh arm64 "$(CURRENT)"
