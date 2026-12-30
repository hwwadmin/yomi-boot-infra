GO ?= go
GOLANGCI_LINT ?= golangci-lint
TEST_PARALLEL ?= 2

# Keep the module list independent of the parent checkout and shell.
MODULE_DIRS := $(dir $(wildcard */go.mod internal/*/go.mod))
PACKAGES := $(addprefix ./,$(addsuffix ...,$(MODULE_DIRS)))

.PHONY: check test vet lint fmt
check: vet test

test:
	$(GO) test -p $(TEST_PARALLEL) $(PACKAGES)

vet:
	$(GO) vet $(PACKAGES)

lint:
	$(GOLANGCI_LINT) run --config .golangci.yml $(PACKAGES)

fmt:
	$(GO) fmt $(PACKAGES)
