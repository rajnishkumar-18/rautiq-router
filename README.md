# Rautiq Pay — AI-Adaptive Smart Payment Orchestration & Routing Engine

**Rautiq Pay** is an ultra-low-latency, fault-tolerant Indian payment orchestration and smart routing engine built in **Rust (Axum)** and **Python (FastAPI)**. It combines **Cost-Aware Thompson Sampling**, **Proof-Carrying AI Rule Guardrails**, **Atomic Idempotent State Transitions**, and **Real-Time Prometheus Telemetry** to maximize payment success rates while minimizing Merchant Discount Rate (MDR) fees—without ever letting an unverified AI decision touch live checkout traffic.

---

## Why Rautiq Pay? (The Problem It Solves)

Modern payment stacks face three critical challenges at scale:
1. **Gateway Downtime & Silent Declines:** Static routing rules fail to adapt quickly when a payment processor (HDFC, Razorpay, Cashfree, PayU) degrades during peak traffic.
2. **High Processing Costs (MDR Leakage):** Routing every transaction to a default gateway wastes significant basis points on MDR fees when cheaper, equally reliable gateways are available.
3. **The AI Hallucination Risk in Fintech:** Putting an LLM directly in the live payment path is dangerous—a single hallucinated retry policy or bad backoff configuration can cause cascading failures or double charges.

**Rautiq Pay solves all three** by isolating the sub-millisecond Rust hot-path from out-of-band AI optimization, enforcing mathematical proof-checking (`HTTP 422` fail-closed guardrails) before any AI-proposed rule can hot-reload into live traffic.

---

## Verified Performance & Guardrail Benchmarks

Measured locally on Windows 11 (release build) via Locust load testing and live telemetry runs:

| Capability | Verified Metric / Result |
| :--- | :--- |
| **Throughput (Locust Load Test)** | **1,080+ RPS** (`5 ms` median, `35 ms` P99, `0%` failures) |
| **Smart Routing Decision (`/v1/route`)** | **`0.183 ms`** (`COST_AWARE_THOMPSON_SAMPLING`, MDR-aware savings) |
| **Atomic Payment Orchestration (`/v1/orchestrate/execute`)** | **`0.103 ms`** (`Initiated → Authorized → Captured` + Idempotency + Shadow Eval) |
| **AI Guardrail Rejection (`POST /v1/ai/apply-rule`)** | **`3.97 ms`** (`HTTP 422` blocking `ExcessiveRetryBudget` & `BackoffTooShort`) |
| **Proof-Carrying AI Hot-Reload** | **`9.10 ms – 18.52 ms`** (`HTTP 200`, zero-downtime routing table update) |
| **One-Click AI Rollback (`/v1/ai/rollback-rule`)** | **`11.40 ms`** (`HTTP 200`, instant state restoration) |

---

## System Architecture

### 1. High-Level Architecture & Telemetry Flow

```mermaid
flowchart LR
    Client[Merchant / Checkout SDK :5500] --> Backend[Python FastAPI Sandbox Backend :7860]
    Client --> Rust[Rust Axum Hot-Path Engine :8080]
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

### 2. Zero-Trust AI Guardrail & Hot-Reload Lifecycle

Every rule proposed by the Autonomous AI Agent must pass deterministic safety invariants before touching live traffic:

```mermaid
sequenceDiagram
    participant Agent as Python AI Agent
    participant Verifier as Rust Proof Verifier
    participant Router as Live Hot-Path Router
    participant Ops as Ops Dashboard (:8090)

    Agent->>Verifier: POST /v1/ai/apply-rule (Unsafe: ExcessiveRetryBudget)
    Verifier-->>Agent: HTTP 422 Unprocessable Entity (Blocked in 3.97 ms)
    Verifier->>Ops: Increment blocked_ai_rules counter

    Agent->>Verifier: POST /v1/ai/apply-rule (Valid Fallback Policy)
    Verifier->>Verifier: Verify Retry Bounds, Backoff & Gateway Health
    Verifier->>Router: Atomic Zero-Downtime Hot-Reload (9–18 ms)
    Verifier-->>Agent: HTTP 200 OK (Rule Active)
    Verifier->>Ops: Update Active Rule Version & Audit Stream

    Ops->>Router: POST /v1/ai/rollback-rule (One-Click Rollback)
    Router-->>Ops: HTTP 200 OK (Restored in 11.40 ms)
```

### 3. Atomic Payment State Machine (Double-Capture Prevention)

Enforces strict, idempotent state transitions so retries or race conditions can never double-charge a customer:

```mermaid
stateDiagram-v2
    [*] --> Initiated : Create Payment (Idempotency Key)
    Initiated --> Authorized : Gateway Auth Success
    Initiated --> Failed : Declined / Timeout (Trigger Smart Fallback)
    Authorized --> Captured : Atomic Capture Confirmed
    Authorized --> Voided : Auth Reversed / Cancelled
    Captured --> Refunded : Merchant Refund
    Captured --> [*]
    Failed --> [*]
    Voided --> [*]
    Refunded --> [*]
```

---

## Core Engineering Highlights

* **Zero-Trust AI Guardrails (`rust-router/src/proof_verifier.rs`):** Untrusted or hallucinated LLM routing proposals (e.g., excessive retry budgets or unsafe backoff timings) are deterministically blocked with `HTTP 422` before touching the live routing table.
* **Sub-Millisecond Cost-Aware Routing (`rust-router/src/decline_router.rs`):** Uses Thompson Sampling to balance real-time gateway success rates (SR) against effective MDR fees, dynamically selecting the optimal processor (`hdfc_direct`, `razorpay`, `cashfree`, `payu`) while tracking live INR savings.
* **Atomic Ledger & Shadow Mode (`state_machine.rs`, `orchestrator.rs`, `shadow_mode.rs`):** Guarantees strict `Initiated → Authorized → Captured` transitions with per-step idempotency keys, while evaluating candidate routing strategies in shadow mode without impacting live users.
* **Dual-Stack End-to-End Orchestration (`backend/` + `sdk/`):** Pairs the high-speed Rust hot-path (`:8080`) with a Python FastAPI sandbox backend (`:7860`) integrated with Razorpay/Cashfree test adapters and an interactive Checkout/QR Scanner SDK (`sdk/demo-checkout.html`).
* **Closed-Loop Autonomous Agent (`ai_agent_demo.py`):** Scrapes live `/metrics`, tests guardrails against adversarial rules, hot-reloads proof-carrying fallback policies, and verifies active hot-path state.
* **Real-Time Ops Control Panel (`ops_dashboard.html` + `serve_dashboard.py`):** 1-second live telemetry dashboard displaying RPS, INR savings, active rule version, guardrail audit stream, and one-click rollback.

---

## Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Hot-Path Routing Engine** | Rust, Axum, Tokio, DashMap, Serde |
| **Payment Backend & AI Agent** | Python, FastAPI, Uvicorn, Pydantic, ONNX Runtime |
| **Checkout & Ops UI** | HTML5, JavaScript (`rautiq.js`, `demo-checkout.html`, `ops_dashboard.html`) |
| **Data & Gateways** | PostgreSQL (Neon), Redis, Razorpay & Cashfree Sandboxes |
| **Observability & Load Testing** | Prometheus, Grafana, Locust |
| **Containerization** | Docker, Docker Compose |

---

## Repository Structure

```text
hyperswitch-ai-router/
├── rust-router/               # Sub-ms Rust Axum hot-path engine (:8080)
│   └── src/
│       ├── main.rs            # HTTP server & API routes
│       ├── decline_router.rs  # Cost-Aware Thompson Sampling router
│       ├── proof_verifier.rs  # Zero-Trust AI guardrail verifier (HTTP 422/200)
│       ├── state_machine.rs   # Idempotent payment state transitions
│       ├── orchestrator.rs    # Atomic execute + shadow evaluation
│       ├── shadow_mode.rs     # Non-blocking shadow candidate evaluator
│       └── metrics.rs         # Lock-free Prometheus telemetry
├── backend/                   # Python FastAPI payment backend & gateway adapters (:7860)
├── sdk/                       # Merchant Checkout UI & QR Scanner demo (:5500)
├── simulator/                 # Traffic & gateway degradation simulator
├── ai_agent_demo.py           # Autonomous AI agent + guardrail demo runner
├── ops_dashboard.html         # Real-time Ops Control Panel UI
├── serve_dashboard.py         # Dashboard static + proxy server (:8090)
├── locustfile_guardroute.py   # High-concurrency Locust load test suite
├── prometheus.yml             # Prometheus scrape configuration
└── docker-compose.yml         # Optional containerized stack
```

---

## Quick Start (End-to-End Local Setup)

### 1. Start the Rust Hot-Path Engine (`:8080`)
```bash
cd rust-router
cargo run --release
```

### 2. Start the Python FastAPI Sandbox Backend (`:7860`)
```bash
cd backend
uvicorn app.main:app --host 127.0.0.1 --port 7860 --reload
```

### 3. Launch the Real-Time Ops Control Panel (`:8090`)
```bash
python serve_dashboard.py
# Open [http://127.0.0.1:8090](http://127.0.0.1:8090) in your browser
```

### 4. Launch the Customer Checkout & QR Scanner SDK (`:5500`)
```bash
cd sdk
python -m http.server 5500
# Open [http://127.0.0.1:5500/demo-checkout.html](http://127.0.0.1:5500/demo-checkout.html)
```

### 5. Run the Autonomous AI Agent & Guardrail Demo
```bash
pip install requests pydantic
python ai_agent_demo.py --mock-llm
```

### 6. Run the High-Concurrency Load Test (Locust)
```bash
locust -f locustfile_guardroute.py --host [http://127.0.0.1:8080](http://127.0.0.1:8080)
# Open [http://127.0.0.1:8089](http://127.0.0.1:8089) and start with 50 users
```

### Optional: Docker Compose Stack
```bash
docker compose up --build -d
```

---

## Key API Endpoints

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/v1/route` | Sub-ms cost-aware gateway selection |
| `POST` | `/v1/orchestrate/execute` | Atomic authorize + capture + shadow evaluation |
| `POST` | `/v1/ai/apply-rule` | Proof-verified AI routing rule hot-reload (`200` / `422`) |
| `POST` | `/v1/ai/rollback-rule` | Instant one-click rollback of an active AI rule |
| `GET` | `/v1/ai/active-rules` | Inspect live hot-path rule version & active gateways |
| `GET` | `/v1/state` | Inspect registered gateway profiles & MDR rates |
| `GET` | `/metrics` | Prometheus text exposition telemetry |

---

## License & Copyright

Copyright (c) 2026 **Rajnish Kumar (Rautiq Pay)**. All Rights Reserved.

Unauthorized copying, redistribution, or commercial use of this repository or any of its source files is strictly governed by the terms in the [LICENSE](./LICENSE) file in the repository root.