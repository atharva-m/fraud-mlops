.PHONY: setup gen format
setup:
	pip install -r requirements.txt || true
	pre-commit install
gen:
	python scripts/generate_transactions.py
format:
	pre-commit run --all-files