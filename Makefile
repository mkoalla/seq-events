.PHONY: lint vet test test-quick stress fuzz test-workflow

PKG        ?= ./...
RUN        ?=
N          ?= 20
FUZZTIME   ?= 60s
TEST_FLAGS ?= -race -count=1 -cpu=1,4 -shuffle=on -parallel=64 -timeout=5m
run_filter  = $(if $(RUN),-run '$(RUN)')

lint:
	golangci-lint run $(PKG)

vet: lint
	go vet $(PKG)

# same as CI (not replicated)
test: vet
	go test $(TEST_FLAGS) $(run_filter) $(PKG)

# (no -race)
test-quick: vet
	go test -count=1 -timeout=2m $(run_filter) $(PKG)

# flake hunting, e.g. make stress RUN=TestConc N=50
stress: vet
	go test -race -count=$(N) -cpu=1,2,4 -timeout=30m $(run_filter) $(PKG)

fuzz: vet
	go test -run '^$$' -fuzz FuzzTrieChordModel -fuzztime $(FUZZTIME) ./tests/

test-workflow:
	act -W .github/workflows/lint-and-test.yml
