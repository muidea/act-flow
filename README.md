# ActFlow

Zero-intrusion lightweight GitHub Actions failover runner built in pure Rust on `modorch-rs` (`0.0.4`, Edition 2024).

## Architecture

- `crates/actflow-proto`: Pure contracts, `TakeoverConfig`, isomorphic 6/7-state machines, MQTT `/v1` topics, SQLite & Web Admin DTOs, and `HealthSnapshotDto`.
- `crates/actflow-workflow`: Pure deterministic GitHub Actions YAML IR, ordered glob/negation trigger filters, Matrix expander & `needs` reducer, DAG topological validator, `${{ ... }}` expression evaluator (with `hashFiles`), Workflow Commands, and cross-chunk sliding-window `SecretMasker`.
- `crates/actflow-mods`: 5 `modorch` Initiators (`ci.store`, `ci.git`, `ci.sandbox`, `ci.github`, `ci.runtime_http`) + 4 Modules (`ci.coordinator`, `ci.worker`, `ci.reporter`, `ci.poller`), including HS256 JWT Cache V2/V1 + Artifact V4 stub and embedded Web Management Console.
- `frontend/`: Zero-build vanilla ES-module Web Management Console (`zero-inline CSP`, fixed-size modals, strictly read-only context drawer, dual responsive breakpoints).
- `bins/actflow`: Single-binary CLI host (`daemon`, `run --local`, `run --repo`, `status`, `logs`, `cache prune`, `doctor`).

## Quick Start

```bash
cp config/takeover.example.toml takeover.toml
cargo run -p actflow -- doctor --config takeover.toml
cargo run -p actflow -- run --local --workflow ci.yml
cargo run -p actflow -- daemon --config takeover.toml
```
