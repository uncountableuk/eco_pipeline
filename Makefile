# eco_pipeline development workflow. Mirrors the glorious-grasslands
# interface (lint/test/coverage-gate entrypoints) so CI and habits transfer.
# Same commands run locally and in CI.

.PHONY: help install lint fix test coverage-gate mypy e2e sync sync-check

.DEFAULT_GOAL := help

help:
	@echo "Available targets:"
	@echo "  install       Install package editable + dev dependencies (user site)"
	@echo "  lint          Ruff check + format check (zero errors AND warnings)"
	@echo "  fix           Ruff auto-fix + format"
	@echo "  test          Pytest, offline only (excludes live E2E)"
	@echo "  coverage-gate Pytest with coverage (fail under 80%)"
	@echo "  mypy          Static types, strict (zero errors)"
	@echo "  e2e           Live GitHub proof (needs GH_TOKEN; default uncountableuk/eco_pipeline, self-cleaning)"
	@echo "  sync          Regenerate harness view from canonical skills (as boot does)"
	@echo "  sync-check    Canonical -> harness skill sync is up to date"

install:
	pip install --user -e . -r requirements-dev.txt

lint:
	ruff check .
	ruff format --check .

fix:
	ruff check --fix .
	ruff format .

test:
	python3 -m pytest tests/ -v -m "not e2e" --ignore=tests/e2e

coverage-gate:
	python3 -m pytest tests/ -v -m "not e2e" --ignore=tests/e2e --cov=eco_pipeline --cov-report=term-missing --cov-fail-under=80

mypy:
	python3 -m mypy src/

e2e:
	python3 -m pytest tests/e2e/ -v

sync:
	python3 scripts/ai-tools/sync_skills.py

sync-check:
	python3 scripts/ai-tools/sync_skills.py --check
