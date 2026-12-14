PYTHON ?= python

.PHONY: install run test lint format profile idempotency all

install:
	$(PYTHON) -m pip install -r requirements-dev.txt

run:
	$(PYTHON) -m txn_pipeline

test:
	$(PYTHON) -m pytest

lint:
	ruff check .
	ruff format --check .

format:
	ruff format .
	ruff check --fix .

profile:
	$(PYTHON) scripts/profile_data.py

idempotency:
	$(PYTHON) -m txn_pipeline && sha256sum data/output/*
	$(PYTHON) -m txn_pipeline && sha256sum data/output/*

all: lint test run
