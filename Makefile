# Go runtime. The existing Python build and release remain independent.
GO ?= go
PYTHON ?= python3
VERSION := $(shell sed -n 's/^__version__ = "\(.*\)"/\1/p' src/infinitum/__init__.py)
GOFLAGS_BUILD = -trimpath -buildvcs=false -ldflags="-s -w -X main.version=$(VERSION)"

.PHONY: go-build go-linux go-test go-parity go-check

go-build:
	CGO_ENABLED=0 $(GO) build $(GOFLAGS_BUILD) -o build/infinitum ./cmd/infinitum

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
	$(PYTHON) -m parity.summaries --binary build/infinitum
	$(PYTHON) -m parity.lifecycle --binary build/infinitum
	$(PYTHON) -m parity.consolidation --binary build/infinitum

go-check: go-test go-parity go-linux

.PHONY: go-dist go-package-check go-image-context go-image-check

go-dist: go-linux
	sh scripts/package-go.sh "$(VERSION)"

go-package-check: go-dist
	sh scripts/test-go-archive.sh "$(VERSION)"

go-image-context: go-linux
	install -Dm755 build/linux-amd64/infinitum build/go-image/linux-amd64/infinitum
	install -Dm755 build/linux-arm64/infinitum build/go-image/linux-arm64/infinitum

go-image-check: go-image-context
	sh scripts/test-go-image.sh amd64 "$(VERSION)"
	sh scripts/test-go-image.sh arm64 "$(VERSION)"
