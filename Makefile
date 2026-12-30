GO ?= go
GOLANGCI_LINT ?= golangci-lint
TEST_PARALLEL ?= 2

# Keep the module list independent of the parent checkout and shell.
MODULE_DIRS := $(dir $(wildcard */go.mod internal/*/go.mod))
PACKAGES := $(addprefix ./,$(addsuffix ...,$(MODULE_DIRS)))

.PHONY: check test vet lint fmt check-modules check-release
check: check-modules vet test

check-modules:
	$(GO) run ./examples/cmd/checkmodules $(MODULE_DIRS)

check-release:
	$(GO) run ./examples/cmd/checkmodules -release $(MODULE_DIRS)

test:
	$(GO) test -p $(TEST_PARALLEL) $(PACKAGES)

vet:
	$(GO) vet $(PACKAGES)

lint:
	$(GOLANGCI_LINT) run --config .golangci.yml $(PACKAGES)

fmt:
	$(GO) fmt $(PACKAGES)
