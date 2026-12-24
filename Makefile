config ?= release
ifneq ($(config),release)
ifneq ($(config),debug)
$(error Unknown configuration "$(config)")
endif
endif

BUILD_DIR := build/$(config)
PONYC := corral run -- ponyc -o $(BUILD_DIR)
ifeq ($(config),debug)
PONYC += --debug
endif

.PHONY: test integration build lint clean

test: build
	$(BUILD_DIR)/tests --ponymaxthreads=2 --sequential

integration: build
	$(BUILD_DIR)/tests --ponymaxthreads=2 --sequential --only=integration/

build: $(BUILD_DIR)/tests $(BUILD_DIR)/fixture

$(BUILD_DIR)/tests: tests $(wildcard tests/*.pony) Makefile lock.json corral.json
	$(PONYC) tests

$(BUILD_DIR)/fixture: tests/fixture $(wildcard tests/fixture/*.pony) Makefile lock.json corral.json
	$(PONYC) tests/fixture

lint:
	corral run -- pony-lint tests tests/fixture

clean:
	rm -f $(BUILD_DIR)/tests $(BUILD_DIR)/fixture
