.PHONY: test lint run-sidecar install-local dist

UV ?= $(shell which uv 2>/dev/null || echo $$HOME/.local/bin/uv)
PLUGIN_DIR := $(HOME)/.gemini/config/plugins/data-studio
DIST_NAME := data-studio-0.1.0

test:
	$(UV) run pytest

lint:
	$(UV) run ruff check data_studio tests

run-sidecar:
	$(UV) run python -B -m data_studio.sidecar_server

install-local:
	mkdir -p $(HOME)/.gemini/config/plugins
	ln -sfn "$(CURDIR)" "$(PLUGIN_DIR)"
	@echo "Linked $(PLUGIN_DIR) -> $(CURDIR)"

dist:
	mkdir -p dist
	tar --exclude='.git' --exclude='.venv' --exclude='__pycache__' --exclude='.pytest_cache' --exclude='.ruff_cache' --exclude='dist' -czf "dist/$(DIST_NAME).tar.gz" .
	@echo "Built dist/$(DIST_NAME).tar.gz"
