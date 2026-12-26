# Project record

## Objective

A Kafka consumer pipeline in Go that keeps a partition moving when a handler fails: transient failures move to tiered retry topics with growing delay, permanent failures go to a dead-letter topic, per-key order is preserved, and Prometheus metrics are exposed.

## Scope

- In scope: the public API documented in [README.md](../README.md), its tests, and Prometheus metrics for processed, retried per tier, dead-lettered and delay-lag counts.
- Out of scope: a franz-go Kafka adapter and real-Kafka testing, which are not implemented in this version; anything that needs additional dependencies or I/O without an accepted ADR.

## Timeline

| Date | Event |
|---|---|
| 2026 | Repository created from the factory utility template. |

## Effort metrics

Measured values only; a value that has not been measured stays "pending measurement".

| Metric | Value |
|---|---|
| Tokens (input / output) | 95366 / 21702 |
| Hours (human) | pending measurement |
| Cost (USD) | 0.1536 |

## Factory run u1402 (measured from API usage)

| Date (UTC) | Phase | Model | Batch | Input | Output | Cache write | Cache read | Cost (USD) |
|---|---|---|---|---|---|---|---|---|
| 2026-12-16 | generation | claude-sonnet-5-5 | yes | 1109 | 7365 | 5450 | 0 | 0.0488 |
| 2026-12-16 | fix-1 | claude-sonnet-5-5 | yes | 14 | 3734 | 10638 | 45155 | 0.0422 |
| 2026-12-16 | audit | claude-sonnet-5-5 | yes | 6 | 1086 | 7342 | 9102 | 0.0206 |
| 2026-12-16 | fix-2 | claude-sonnet-5-5 | yes | 12 | 3528 | 10418 | 34145 | 0.0402 |
| 2026-12-16 | docs | claude-haiku-5-5 | yes | 5823 | 5989 | 0 | 0 | 0.0018 |

Total: $0.1536. Prices: Anthropic list prices. Providers serve the current version of each model id, so the date tells which version answered; versions, launch stages and price sources per line are in the factory's model register (docs/MODELS.md).

### Run summary

| Field | Value |
|---|---|
| Configuration | config-2 |
| Generation model | claude-sonnet-5-5 |
| Generation effort | low |
| Fix rounds | 2 |
| Elapsed (queue to ready) | 35.5 min |

| Round | Gate results |
|---|---|
| 0 | format ok, vet failed |
| 1 | format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities ok, osv ok |
| 2 | format ok, vet ok, security ok, semgrep ok, tests ok, docs ok, secrets ok, vulnerabilities ok, osv ok |
