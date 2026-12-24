config ?= release
ifneq ($(config),release)
ifneq ($(config),debug)
$(error Unknown configuration "$(config)")
endif
endif

BUILD_DIR := build/$(config)
PONYC := corral run -- ponyc -Dopenssl_3.0.x -o $(BUILD_DIR)
ifeq ($(config),debug)
PONYC += --debug
endif

.PHONY: test integration build lint clean

DEADLINES := integration/passthrough/deadline/

test: build
	$(BUILD_DIR)/tests --ponymaxthreads=2 --sequential --exclude=$(DEADLINES)
	$(BUILD_DIR)/tests --ponymaxthreads=2 --only=$(DEADLINES)

integration: build
	$(BUILD_DIR)/tests --ponymaxthreads=2 --sequential --only=integration/ --exclude=$(DEADLINES)
	$(BUILD_DIR)/tests --ponymaxthreads=2 --only=$(DEADLINES)

EXAMPLE := examples/passthrough
EXAMPLE_SOURCES := $(EXAMPLE) $(wildcard $(EXAMPLE)/*.pony)
COMMON := Makefile lock.json corral.json

build: $(BUILD_DIR)/tests $(BUILD_DIR)/fixture $(BUILD_DIR)/passthrough

$(BUILD_DIR)/passthrough: $(EXAMPLE_SOURCES) $(COMMON)
	$(PONYC) $(EXAMPLE)

$(BUILD_DIR)/tests: tests $(wildcard tests/*.pony) $(EXAMPLE_SOURCES) $(COMMON)
	$(PONYC) tests

$(BUILD_DIR)/fixture: tests/fixture $(wildcard tests/fixture/*.pony) $(COMMON)
	$(PONYC) tests/fixture

lint:
	corral run -- pony-lint tests tests/fixture $(EXAMPLE)

clean:
	rm -f $(BUILD_DIR)/tests $(BUILD_DIR)/fixture $(BUILD_DIR)/passthrough
