config ?= release
ifneq ($(config),release)
ifneq ($(config),debug)
$(error Unknown configuration "$(config)")
endif
endif

BUILD_DIR := build/$(config)
PONYC := corral run -- ponyc -p . -Dopenssl_3.0.x -o $(BUILD_DIR)
ifeq ($(config),debug)
PONYC += --debug
endif

.PHONY: typecheck test integration build lint clean

# A new child can inherit sockets that another test needs to close.
test: build typecheck
	$(BUILD_DIR)/tests --ponymaxthreads=2 --sequential

integration: build
	$(BUILD_DIR)/tests --ponymaxthreads=2 --sequential --only=integration/

EXAMPLE := examples/passthrough
FORWARD := examples/multi_worker_forwarding
DETECTOR := examples/multi_partition_detector
DETECTOR_SOURCES := $(DETECTOR) $(wildcard $(DETECTOR)/*.pony)
SHORT := examples/short_frames
ALERTS := examples/alerts_stateless
PAIRS := examples/alerts_local_aggregations
TOTALS_PAIR := examples/local_totals
WINDOWS := examples/alerts_windowed
MARKET := examples/market_spread
TOTALS := examples/alerts_stateful
ALPHABET := examples/alphabet
TWO_SINKS := examples/two_sinks
WORDS := examples/word_count
COMMITTED := examples/committed_word_count
REPLAY_SENDER := examples/replay_sender
RECEIVER := examples/receiver
EXTERNAL := examples/external_sender
EXAMPLES := $(EXAMPLE) $(FORWARD) $(DETECTOR) $(SHORT) $(TOTALS) $(ALERTS) $(ALPHABET) \
            $(PAIRS) $(TOTALS_PAIR) $(WINDOWS) $(MARKET) $(TWO_SINKS) \
            $(WORDS) $(COMMITTED) $(REPLAY_SENDER) $(RECEIVER) $(EXTERNAL)
EXAMPLE_BINS := $(addprefix $(BUILD_DIR)/,$(notdir $(EXAMPLES)))
WORD_SOURCES := $(WORDS) $(wildcard $(WORDS)/*.pony)
ALPHABET_SOURCES := $(ALPHABET) $(wildcard $(ALPHABET)/*.pony)
MARKET_SOURCES := $(MARKET) $(wildcard $(MARKET)/*.pony)
EXAMPLE_SOURCES := $(EXAMPLE) $(wildcard $(EXAMPLE)/*.pony)
REPLAY_SENDER_SOURCES := $(REPLAY_SENDER) $(wildcard $(REPLAY_SENDER)/*.pony)
COMMON := Makefile lock.json corral.json
LIB := fitzroy $(wildcard fitzroy/*.pony) $(COMMON)

build: $(BUILD_DIR)/typed $(BUILD_DIR)/tests $(BUILD_DIR)/fixture \
       $(EXAMPLE_BINS)

$(BUILD_DIR)/typed: tests/typed $(wildcard tests/typed/*.pony) $(LIB)
	$(PONYC) tests/typed

$(BUILD_DIR)/passthrough: $(EXAMPLE_SOURCES) $(LIB)
	$(PONYC) $(EXAMPLE)

$(BUILD_DIR)/multi_partition_detector: $(DETECTOR_SOURCES) $(LIB)
	$(PONYC) $(DETECTOR)

$(BUILD_DIR)/multi_worker_forwarding: $(FORWARD) $(wildcard $(FORWARD)/*.pony) $(LIB)
	$(PONYC) $(FORWARD)

$(BUILD_DIR)/short_frames: $(SHORT) $(wildcard $(SHORT)/*.pony) $(LIB)
	$(PONYC) $(SHORT)

$(BUILD_DIR)/alerts_stateless: $(ALERTS) $(wildcard $(ALERTS)/*.pony) $(LIB)
	$(PONYC) $(ALERTS)

$(BUILD_DIR)/alerts_stateful: $(TOTALS) $(wildcard $(TOTALS)/*.pony) $(LIB)
	$(PONYC) $(TOTALS)

$(BUILD_DIR)/alerts_local_aggregations: $(PAIRS) $(wildcard $(PAIRS)/*.pony) $(LIB)
	$(PONYC) $(PAIRS)

$(BUILD_DIR)/local_totals: $(TOTALS_PAIR) $(wildcard $(TOTALS_PAIR)/*.pony) $(LIB)
	$(PONYC) $(TOTALS_PAIR)

$(BUILD_DIR)/alerts_windowed: $(WINDOWS) $(wildcard $(WINDOWS)/*.pony) $(LIB)
	$(PONYC) $(WINDOWS)

$(BUILD_DIR)/market_spread: $(MARKET_SOURCES) $(LIB)
	$(PONYC) $(MARKET)

$(BUILD_DIR)/two_sinks: $(TWO_SINKS) $(wildcard $(TWO_SINKS)/*.pony) $(ALPHABET_SOURCES) $(LIB)
	$(PONYC) $(TWO_SINKS)

$(BUILD_DIR)/alphabet: $(ALPHABET_SOURCES) $(LIB)
	$(PONYC) $(ALPHABET)

$(BUILD_DIR)/word_count: $(WORD_SOURCES) $(LIB)
	$(PONYC) $(WORDS)

$(BUILD_DIR)/committed_word_count: $(COMMITTED) $(wildcard $(COMMITTED)/*.pony) $(WORD_SOURCES) $(LIB)
	$(PONYC) $(COMMITTED)

$(BUILD_DIR)/external_sender: $(EXTERNAL) $(wildcard $(EXTERNAL)/*.pony) $(COMMON)
	$(PONYC) $(EXTERNAL)

$(BUILD_DIR)/receiver: $(RECEIVER) $(wildcard $(RECEIVER)/*.pony) $(LIB)
	$(PONYC) $(RECEIVER)

$(BUILD_DIR)/replay_sender: $(REPLAY_SENDER_SOURCES) $(COMMON)
	$(PONYC) $(REPLAY_SENDER)

$(BUILD_DIR)/tests: tests $(wildcard tests/*.pony) $(ALPHABET_SOURCES) $(MARKET_SOURCES) $(DETECTOR_SOURCES) $(WORD_SOURCES) $(LIB)
	$(PONYC) tests

$(BUILD_DIR)/fixture: tests/fixture $(wildcard tests/fixture/*.pony) $(COMMON)
	$(PONYC) tests/fixture

TYPE_ERRORS := $(BUILD_DIR)/type-errors.log

typecheck: $(BUILD_DIR)/typed
	@status=0; $(PONYC) --pass=expr tests/negative > $(TYPE_ERRORS) 2>&1 || status=$$?; \
	if [ "$$status" != 255 ]; then cat $(TYPE_ERRORS); exit 1; fi
	@sed -n '/^Error:$$/{n;s/^.*negative\.pony:[0-9]*:[0-9]*: //p;n;p;}' $(TYPE_ERRORS) \
	  | diff -u tests/negative/expected.txt - || { cat $(TYPE_ERRORS); exit 1; }

# Run the linter in groups to limit peak memory use.
PONY_LINT := corral run -- sh -c \
  'PONYPATH="$$PWD$${PONYPATH:+:$$PONYPATH}" exec pony-lint --ponymaxthreads=2 "$$@"' sh

lint:
	$(PONY_LINT) fitzroy
	$(PONY_LINT) $(wildcard tests/*.pony) tests/typed tests/fixture
	$(PONY_LINT) $(EXAMPLES)

clean:
	rm -f $(BUILD_DIR)/typed $(TYPE_ERRORS) $(BUILD_DIR)/tests \
	  $(BUILD_DIR)/fixture $(EXAMPLE_BINS)
