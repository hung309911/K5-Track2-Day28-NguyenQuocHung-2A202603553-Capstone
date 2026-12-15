PYTHON ?= python3
.PHONY: models up test verify stop status init demo
models up test verify stop status init demo:
	$(PYTHON) ops.py $@
