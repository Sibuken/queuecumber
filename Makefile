.PHONY: verify-001
verify-001:
	python3 spec/tools/check_specs.py
	python3 tests/verify.py
