.PHONY: build test lint up down check loss loss-proof graph-proof engine-proof alert-proof

# macOS has python3 but no python. The worker tests need worker/.venv (worker/README.md).
PYTHON ?= $(shell command -v python || command -v python3)
WORKER_PYTHON ?= $(or $(abspath $(firstword $(wildcard worker/.venv/bin/python worker/.venv/Scripts/python.exe))),$(PYTHON))

build:
	go build ./...

test:
	go test ./...
	cd worker && $(WORKER_PYTHON) -m pytest
	$(PYTHON) -m unittest scripts/test_engine_proof.py

lint:
	go vet ./...

# Taproot stack plus the OpenTelemetry demo. The scripts also run without make (bash scripts/up.sh).
up:
	bash scripts/up.sh

down:
	bash scripts/down.sh

check:
	bash scripts/check-pipeline.sh
	bash scripts/check-grafana.sh
	bash scripts/check-demo.sh
	bash scripts/check-sensors.sh
	bash scripts/check-loss.sh -window 5m
	bash scripts/check-graph.sh

# Lost or duplicated points over the last 10 minutes (M3).
loss:
	bash scripts/check-loss.sh

# M3 proof: break each pipeline part in turn (about 17 minutes), then check nothing was lost or
# stored twice. One scenario: bash scripts/check-loss.sh --outage <name>
loss-proof:
	bash scripts/check-loss.sh --all

# M5 proof: the graph shows checkout -> kafka -> fraud-detection and the order workers, learned
# from spans and connections alone (a blank graph rebuilt from the data matches the live one).
graph-proof:
	bash scripts/check-graph.sh

# M6 proof: break the shop three ways (ad CPU, Kafka flood, email memory leak), about an hour,
# and check the engine names each cause by itself. One drill: bash scripts/check-engine.sh --scenario ad
engine-proof:
	bash scripts/check-engine.sh

# M9 proof: flip the Kafka flag, get one email naming kafka, with the mail server down at first.
alert-proof:
	bash scripts/check-alerts.sh
