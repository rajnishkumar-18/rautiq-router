# Rautiq Pay — AI-Adaptive Smart Payment Orchestration & Routing Engine

Ultra-low-latency Indian payment router built in **Rust (Axum)** with **Cost-Aware Thompson Sampling**, **Proof-Carrying AI Rule Guardrails**, **Atomic Idempotent State Transitions**, and **Real-Time Prometheus Telemetry**.

---

## Verified Performance & Guardrail Benchmarks

Measured locally on Windows 11 (release build) via Locust load testing and live telemetry runs:

| Capability | Verified Metric / Result |
| :--- | :--- |
| **Throughput (Locust Load Test)** | **1,080+ RPS** (`5 ms` median, `35 ms` P99) |
| **Smart Routing Decision (`/v1/route`)** | **`0.183 ms`** (`COST_AWARE_THOMPSON_SAMPLING`, MDR-aware savings) |
| **Atomic Payment Orchestration (`/v1/orchestrate/execute`)** | **`0.103 ms`** (`Initiated → Authorized → Captured` + Idempotency + Shadow Eval) |
| **AI Guardrail Rejection (`POST /v1/ai/apply-rule`)** | **`3.97 ms`** (`HTTP 422` blocking `ExcessiveRetryBudget` & `BackoffTooShort`) |
| **Proof-Carrying AI Hot-Reload** | **`9.10 ms – 18.52 ms`** (`HTTP 200`, zero-downtime routing table update) |
| **One-Click AI Rollback (`/v1/ai/rollback-rule`)** | **`11.40 ms`** (`HTTP 200`, instant state restoration) |

---

## System Architecture

```mermaid
flowchart LR
    Client[Merchant / Checkout SDK] --> Rust[Rust Axum Hot-Path Engine :8080]
    Rust --> Router[Cost-Aware Thompson Sampling Router]
    Rust --> SM[Idempotent Payment State Machine]
    Rust --> Shadow[Shadow Mode Evaluator]
    Rust --> Verifier[Proof-Carrying AI Verifier]
    Rust --> Metrics[Lock-Free Prometheus /metrics]

    Metrics --> Agent[Python Autonomous AI Agent]
    Agent -->|POST /v1/ai/apply-rule| Verifier
    Verifier -->|HTTP 422 Unsafe| Blocked[Rejected Before Hot-Path]
    Verifier -->|HTTP 200 Verified| Router

    Metrics --> Dash[Real-Time Ops Dashboard :8090]
    Metrics --> Prom[Prometheus :9090] --> Graf[Grafana :3000]
```

## Core Engineering Highlights

* **Zero-Trust AI Guardrails (`proof_verifier.rs`):** Untrusted or hallucinated LLM routing proposals (e.g., excessive retry budgets or unsafe backoff timings) are deterministically blocked with `HTTP 422` before touching the live routing table.
* **Sub-Millisecond Cost-Aware Routing (`decline_router.rs`):** Balances gateway success rate (SR) against effective MDR fees to select the highest-value processor (`hdfc_direct`, `razorpay`, `cashfree`, `payu`) while tracking live INR savings.
* **Atomic Ledger & Double-Capture Prevention (`state_machine.rs`, `orchestrator.rs`):** Enforces strict state transitions (`Initiated → Authorized → Captured`) with per-step idempotency keys and shadow candidate evaluation (`shadow_mode.rs`).
* **Closed-Loop Autonomous Agent (`ai_agent_demo.py`):** Scrapes live `/metrics`, validates guardrails against adversarial rules, hot-reloads proof-carrying fallback policies, and verifies active hot-path state.
* **Real-Time Ops Control Panel (`ops_dashboard.html` + `serve_dashboard.py`):** 1-second live telemetry dashboard with INR savings tracking, active rule inspector, guardrail simulator, and one-click rollback.

---

## Quick Start (Local Setup)

### 1. Start the Rust Hot-Path Engine
```bash
cd rust-router
cargo run --release
```

### 2. Run the Autonomous AI Agent Demo
```bash
pip install requests pydantic
python ai_agent_demo.py --mock-llm
```

### 3. Launch the Real-Time Ops Control Panel
```bash
python serve_dashboard.py
# Open [http://127.0.0.1:8090](http://127.0.0.1:8090) in your browser
```

### Optional: Production Stack (Docker Compose)
```bash
docker compose up --build -d
```

---

## Key API Endpoints

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/v1/route` | Sub-ms cost-aware gateway selection |
| `POST` | `/v1/orchestrate/execute` | Atomic authorize + capture + shadow evaluation |
| `POST` | `/v1/ai/apply-rule` | Proof-verified AI routing rule hot-reload |
| `POST` | `/v1/ai/rollback-rule` | Instant rollback of an active AI rule |
| `GET` | `/v1/ai/active-rules` | Inspect live hot-path rule version & gateways |
| `GET` | `/v1/state` | Inspect registered gateway profiles |
| `GET` | `/metrics` | Prometheus text exposition telemetry |

---

## License & Copyright

Copyright (c) 2026 **Rajnish Kumar (Rautiq Pay)**. All Rights Reserved.

Unauthorized copying, redistribution, or commercial use of this repository or any of its source files is strictly governed by the terms in the [LICENSE](./LICENSE) file in the repository root.