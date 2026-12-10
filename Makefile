# eco_pipeline development workflow. Mirrors the glorious-grasslands
# interface (lint/test/coverage-gate entrypoints) so CI and habits transfer.
# Same commands run locally and in CI.

.PHONY: help install lint fix test coverage-gate

.DEFAULT_GOAL := help

help:
	@echo "Available targets:"
	@echo "  install       Install package editable + dev dependencies (user site)"
	@echo "  lint          Ruff check + format check (zero errors AND warnings)"
	@echo "  fix           Ruff auto-fix + format"
	@echo "  test          Pytest (verbose OK, zero skipped)"
	@echo "  coverage-gate Pytest with coverage (fail under 80%)"

install:
	pip install --user -e . -r requirements-dev.txt

lint:
	ruff check .
	ruff format --check .

fix:
	ruff check --fix .
	ruff format .

test:
	python3 -m pytest tests/ -v

coverage-gate:
	python3 -m pytest tests/ -v --cov=eco_pipeline --cov-report=term-missing --cov-fail-under=80
