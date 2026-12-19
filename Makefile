.PHONY: verify-001
verify-001:
	python3 spec/tools/check_specs.py
	python3 tests/verify.py

.PHONY: verify-002
verify-002:
	python3 spec/tools/check_specs.py
	python3 runtime_tests/verify.py

.PHONY: verify-003
verify-003:
	python3 spec/tools/check_specs.py
	python3 workflow_tests/verify.py

.PHONY: verify-004
verify-004:
	python3 spec/tools/check_specs.py
	python3 scheduling_tests/verify.py
