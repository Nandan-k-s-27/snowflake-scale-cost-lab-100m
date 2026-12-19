.PHONY: run-100m run-100m-reuse test

ifeq ($(OS),Windows_NT)
PYTHON := .venv/Scripts/python.exe
else
PYTHON := .venv/bin/python
endif

run-100m:
	$(PYTHON) scripts/run_all_experiments.py --rows 100000000

run-100m-reuse:
	$(PYTHON) scripts/run_all_experiments.py --rows 100000000 --skip-build

test:
	$(PYTHON) -m pytest
