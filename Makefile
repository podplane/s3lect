.PHONY: help setup fmt lint test tag

# Go tools are pinned in tools/go.mod, so their dependencies stay out of ours
GOTOOL := go tool -modfile=tools/go.mod

help:
	@echo "Available targets:"
	@echo "  setup - Install pinned non-Go tools (needs mise)"
	@echo "  fmt   - Format Go code"
	@echo "  lint  - Run golangci-lint, actionlint, and zizmor"
	@echo "  test  - Run tests"
	@echo "  tag   - Tag a new release (usage: make tag VERSION=v1.0.0)"

setup:
	mise install

fmt:
	go fmt ./...

lint:
	$(GOTOOL) golangci-lint run
	$(GOTOOL) actionlint
	mise exec -- zizmor .github

test:
	go test -v -race -coverprofile=coverage.out ./...

tag:
	@if [ -z "$(VERSION)" ]; then \
		echo "ERROR: VERSION is required. Usage: make tag VERSION=v1.0.0"; \
		exit 1; \
	fi
	git tag -a $(VERSION) -m "$(VERSION)"
	@echo "To push tag run:"
	@echo "  git push origin $(VERSION)"
