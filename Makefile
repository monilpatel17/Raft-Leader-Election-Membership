GO      ?= go
PKGS    := ./...
BIN     := bin/raftd

.PHONY: all
all: fmt vet test

## build: compile the runnable TCP node into bin/raftd
.PHONY: build
build:
	@mkdir -p bin
	$(GO) build -o $(BIN) ./cmd/raftd
	@echo "built $(BIN)"

## test: full suite, including the seeded chaos safety runs (~45s)
.PHONY: test
test:
	$(GO) test -count=1 $(PKGS)

## test-short: skip the long-running measurement and chaos loops (~20s)
.PHONY: test-short
test-short:
	$(GO) test -count=1 -short $(PKGS)

## verbose: full suite with the measured numbers printed
.PHONY: verbose
verbose:
	$(GO) test -count=1 -v $(PKGS)

## race: the one that matters -- data races in RPC handlers are the classic bug
.PHONY: race
race:
	$(GO) test -count=1 -race $(PKGS)

## bench: failover latency, split-vote convergence, and hot-path microbenchmarks
.PHONY: bench
bench:
	$(GO) test -count=1 -v -run 'TestFailoverLatency|TestElectionRoundsUnderSplitVotes' $(PKGS)
	$(GO) test -run XXX -bench . -benchtime 200000x $(PKGS)

## safety: just the seeded chaos scenarios, printing the headline result
.PHONY: safety
safety:
	$(GO) test -count=1 -v -run TestSeededChaosNoSplitBrain $(PKGS) | grep -E 'SAFETY RUN|FAIL|ok'

## smoke: start a real 3-node TCP cluster, kill the leader, verify failover
.PHONY: smoke
smoke:
	bash scripts/tcp_smoke.sh

## cluster: run a 3-node cluster locally in the foreground (Ctrl-C to stop)
.PHONY: cluster
cluster: build
	@echo "starting 3 nodes; kill the leader's process to watch a failover"
	@mkdir -p /tmp/raft-demo
	./$(BIN) -id 0 -peers 0=127.0.0.1:9000,1=127.0.0.1:9001,2=127.0.0.1:9002 \
		-data /tmp/raft-demo/0 -status 127.0.0.1:8080 -v & \
	./$(BIN) -id 1 -peers 0=127.0.0.1:9000,1=127.0.0.1:9001,2=127.0.0.1:9002 \
		-data /tmp/raft-demo/1 -status 127.0.0.1:8081 -v & \
	./$(BIN) -id 2 -peers 0=127.0.0.1:9000,1=127.0.0.1:9001,2=127.0.0.1:9002 \
		-data /tmp/raft-demo/2 -status 127.0.0.1:8082 -v & \
	wait

.PHONY: fmt
fmt:
	$(GO) fmt $(PKGS)

.PHONY: vet
vet:
	$(GO) vet $(PKGS)

.PHONY: clean
clean:
	rm -rf bin /tmp/raft-demo
	$(GO) clean -testcache

.PHONY: help
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/## /  /'
