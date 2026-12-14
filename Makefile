# S3lect <https://s3lect.dev>
# Copyright The Podplane Authors
# SPDX-License-Identifier: Apache-2.0

.DEFAULT_GOAL := help

# Go tools are pinned in tools/go.mod, so their dependencies stay out of ours
GOTOOL := go tool -modfile=tools/go.mod

# Keep in step with the github/gh-actions-lock@verify/ version in ci.yaml
GH_ACTIONS_LOCK_VERSION := v0.5.1

.PHONY: help setup fmt lint precommit test clean tag

help: ## Show available targets
	@echo "Usage: make <target>"
	@awk 'BEGIN {FS = ":.*?## "} /^##@/ {printf "\n\033[1m%s\033[0m\n", substr($$0, 5)} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

setup: ## Install pinned tools and git hooks
	@command -v go >/dev/null 2>&1 || { echo "go is required but not installed"; exit 1; }
	@command -v mise >/dev/null 2>&1 || { echo "mise is required but not installed (https://mise.jdx.dev)"; exit 1; }
	@mise install
	@mise exec -- gh actions-lock --version 2>/dev/null | grep -qx 'actions-lock version $(GH_ACTIONS_LOCK_VERSION)' || { \
		mise exec -- gh extension remove actions-lock >/dev/null 2>&1 || true; \
		mise exec -- gh extension install github/gh-actions-lock --pin $(GH_ACTIONS_LOCK_VERSION); \
	}
	@$(GOTOOL) golangci-lint version
	@cp scripts/git-hooks/pre-commit .git/hooks/pre-commit
	@cp scripts/git-hooks/commit-msg .git/hooks/commit-msg
	@chmod +x .git/hooks/pre-commit .git/hooks/commit-msg
	@echo "Tools and git hooks installed."

##@ Build & Test

fmt: ## Format Go source files
	@go fmt ./...

lint: ## Run golangci-lint, shellcheck, actionlint and zizmor
	@$(GOTOOL) golangci-lint run
	@mise exec -- shellcheck scripts/git-hooks/*
	@mise exec -- $(GOTOOL) actionlint
	@# -qq hides zizmor's notes on offline mode and lockfile support. Strict
	@# collection fails on files it can't parse rather than warning.
	@mise exec -- zizmor -qq --strict-collection .github

precommit: ## Check formatting, go.mod, the actions lockfile and lint (read-only)
	@UNFORMATTED=$$(gofmt -l .); \
	if [ -n "$$UNFORMATTED" ]; then \
		echo "The following files need formatting (run 'make fmt'):"; \
		echo "$$UNFORMATTED"; \
		exit 1; \
	fi
	@go mod tidy -diff
	@cd tools && go mod tidy -diff
	@mise exec -- gh actions-lock --verify-local >/dev/null
	@$(MAKE) --no-print-directory lint

test: ## Run tests with the race detector
	@go test -race -coverprofile=coverage.out ./...

clean: ## Remove generated local files
	@rm -f coverage.out coverage.html

##@ Release

tag: ## Tag a release (usage: make tag VERSION=v1.2.0)
	@if [ -z "$(VERSION)" ]; then \
		echo "ERROR: VERSION is required. Usage: make tag VERSION=v1.2.0"; \
		exit 1; \
	fi
	git tag -a $(VERSION) -m "$(VERSION)"
	@echo "To push tag run:"
	@echo "  git push origin $(VERSION)"
