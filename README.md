<div align="center">

# ⚡ Rautiq Pay
### AI-Adaptive Smart Payment Orchestration & Zero-Trust Routing Engine

<p align="center">
  <img src="https://img.shields.io/badge/Rust-Axum%20%7C%20Tokio-000000?style=for-the-badge&logo=rust&logoColor=white" alt="Rust" />
  <img src="https://img.shields.io/badge/Python-FastAPI%20%7C%20ONNX-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python" />
  <img src="https://img.shields.io/badge/Throughput-1,080%2B%20RPS-00C853?style=for-the-badge" alt="Throughput" />
  <img src="https://img.shields.io/badge/Routing%20Latency-0.18%20ms-FF6D00?style=for-the-badge" alt="Latency" />
  <img src="https://img.shields.io/badge/AI%20Guardrails-Fail--Closed%20422-D50000?style=for-the-badge" alt="Guardrails" />
</p>

<p align="center">
  <img src="https://img.shields.io/badge/PostgreSQL-Neon-4169E1?style=flat-square&logo=postgresql&logoColor=white" />
  <img src="https://img.shields.io/badge/Redis-Upstash-DC382D?style=flat-square&logo=redis&logoColor=white" />
  <img src="https://img.shields.io/badge/Prometheus-Metrics-E6522C?style=flat-square&logo=prometheus&logoColor=white" />
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white" />
  <img src="https://img.shields.io/badge/License-Proprietary-informational?style=flat-square" />
</p>

**Sub-millisecond payment routing meets mathematically verified AI.**  
Maximize payment success rates, minimize MDR fees, and block hallucinated AI rules *before* they ever touch live checkout traffic.

[🚀 Benchmarks](#-verified-performance--guardrail-benchmarks) •
[🏗️ Architecture](#️-system-architecture) •
[🧠 Engineering Highlights](#-core-engineering-highlights) •
[⚙️ Quick Start](#️-quick-start-local-end-to-end) •
[📡 API Reference](#-key-api-endpoints)

</div>

---

## 🎯 Why Rautiq Pay?

Modern payment stacks break down at scale due to three core problems:
* **Silent Gateway Downtime:** Static routing rules react too slowly when a processor (`HDFC`, `Razorpay`, `Cashfree`, `PayU`) degrades during peak load.
* **MDR Cost Leakage:** Defaulting traffic to a single gateway wastes basis points on Merchant Discount Rate (MDR) fees when cheaper, equally healthy gateways are available.
* **AI Hallucination Risk in Fintech:** Putting an LLM directly in the live checkout path is unsafe—one bad retry budget or short backoff can trigger cascading failures or double charges.

> [!IMPORTANT]
> **The Rautiq Solution:** Rautiq Pay isolates the **sub-millisecond Rust hot-path (`0.18 ms`)** from out-of-band AI optimization. Every AI-proposed routing rule must pass a **deterministic mathematical proof-verifier (`HTTP 422` fail-closed)** before it is allowed to hot-reload into live traffic.

---

## 🚀 Verified Performance & Guardrail Benchmarks

Measured locally on Windows 11 (release build) via **Locust** load testing and live telemetry runs:

| Capability | Endpoint / Component | Verified Result |
| :--- | :--- | :--- |
| 🔥 **Peak Throughput** | Locust Load Test (`50` concurrent users) | **`1,080+ RPS`** (`5 ms` median, `35 ms` P99, **`0%` failures**) |
| ⚡ **Smart Routing Decision** | `POST /v1/route` | **`0.183 ms`** (`COST_AWARE_THOMPSON_SAMPLING`, live INR savings) |
| 🔒 **Atomic Orchestration** | `POST /v1/orchestrate/execute` | **`0.103 ms`** (`Initiated → Authorized → Captured` + Shadow Eval) |
| 🛡️ **AI Guardrail Block** | `POST /v1/ai/apply-rule` (Unsafe) | **`3.97 ms`** (**`HTTP 422`** blocking `ExcessiveRetryBudget` & `BackoffTooShort`) |
| ♻️ **Zero-Downtime Hot-Reload** | `POST /v1/ai/apply-rule` (Verified) | **`9.10 ms – 18.52 ms`** (**`HTTP 200`**, live routing table swap) |
| ⏪ **One-Click AI Rollback** | `POST /v1/ai/rollback-rule` | **`11.40 ms`** (**`HTTP 200`**, instant state restoration) |

---

## 🏗️ System Architecture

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

Every rule proposed by the Autonomous AI Agent must pass strict safety invariants before touching live traffic:

```mermaid
sequenceDiagram
    participant Agent as 🤖 Python AI Agent
    participant Verifier as 🛡️ Rust Proof Verifier
    participant Router as ⚡ Live Hot-Path Router
    participant Ops as 📊 Ops Dashboard (:8090)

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
    Initiated --> Failed : Declined / Timeout (Smart Fallback)
    Authorized --> Captured : Atomic Capture Confirmed
    Authorized --> Voided : Auth Reversed / Cancelled
    Captured --> Refunded : Merchant Refund
    Captured --> [*]
    Failed --> [*]
    Voided --> [*]
    Refunded --> [*]
```

---

## 🧠 Core Engineering Highlights

| Pillar | Implementation & Impact |
| :--- | :--- |
| 🛡️ **Zero-Trust AI Guardrails** | `rust-router/src/proof_verifier.rs` — Deterministically blocks hallucinated or unsafe LLM routing proposals with `HTTP 422` before they touch the live routing table. |
| 💰 **Cost-Aware Thompson Sampling** | `rust-router/src/decline_router.rs` — Dynamically balances real-time gateway Success Rate (SR) against effective MDR fees across `hdfc_direct`, `razorpay`, `cashfree`, and `payu`. |
| 🔐 **Atomic Ledger & Shadow Mode** | `state_machine.rs`, `orchestrator.rs`, `shadow_mode.rs` — Guarantees idempotent `Initiated → Authorized → Captured` transitions while evaluating candidate strategies in non-blocking shadow mode. |
| 💳 **End-to-End Checkout & Sandbox** | `backend/` + `sdk/` — Pairs the Rust hot-path (`:8080`) with a Python FastAPI backend (`:7860`), Razorpay/Cashfree sandboxes, and an interactive Checkout/QR Scanner UI (`:5500`). |
| 🤖 **Closed-Loop Autonomous Agent** | `ai_agent_demo.py` — Scrapes live `/metrics`, tests guardrails against adversarial rules, hot-reloads verified fallback policies, and validates active hot-path state. |
| 📊 **Real-Time Ops Control Panel** | `ops_dashboard.html` + `serve_dashboard.py` — 1-second live telemetry UI displaying RPS, INR savings, active rule version, guardrail audit stream, and one-click rollback. |

---

## 🛠️ Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Hot-Path Routing Engine** | Rust, Axum, Tokio, DashMap, Serde |
| **Payment Backend & AI Agent** | Python, FastAPI, Uvicorn, Pydantic, ONNX Runtime |
| **Checkout & Ops UI** | HTML5, JavaScript (`rautiq.js`, `demo-checkout.html`, `ops_dashboard.html`) |
| **Data & Gateways** | PostgreSQL (Neon), Redis (Upstash), Razorpay & Cashfree Sandboxes |
| **Observability & Load Testing** | Prometheus, Grafana, Locust |
| **Infrastructure** | Docker, Docker Compose |

---

<details>
<summary><b>📂 Click to expand Repository Structure</b></summary>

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

</details>

---

## ⚙️ Quick Start (Local End-to-End)

> [!TIP]
> Run each service in its own terminal tab to observe live routing, AI guardrail blocks, and Ops Dashboard updates simultaneously.

**1. Start the Rust Hot-Path Engine (`:8080`)**
```bash
cd rust-router
cargo run --release
```

**2. Start the Python FastAPI Sandbox Backend (`:7860`)**
```bash
cd backend
uvicorn app.main:app --host 127.0.0.1 --port 7860 --reload
```

**3. Launch the Real-Time Ops Control Panel (`:8090`)**
```bash
python serve_dashboard.py
# Open -> [http://127.0.0.1:8090](http://127.0.0.1:8090)
```

**4. Launch the Customer Checkout & QR Scanner SDK (`:5500`)**
```bash
cd sdk
python -m http.server 5500
# Open -> [http://127.0.0.1:5500/demo-checkout.html](http://127.0.0.1:5500/demo-checkout.html)
```

**5. Run the Autonomous AI Agent & Guardrail Demo**
```bash
pip install requests pydantic
python ai_agent_demo.py --mock-llm
```

**6. Run High-Concurrency Load Testing (Locust)**
```bash
locust -f locustfile_guardroute.py --host [http://127.0.0.1:8080](http://127.0.0.1:8080)
# Open -> [http://127.0.0.1:8089](http://127.0.0.1:8089) (start with 50 users)
```

*(Optional)* **Docker Compose Stack:**
```bash
docker compose up --build -d
```

---

## 📡 Key API Endpoints

<details>
<summary><b>🔗 Click to view all Rust Hot-Path API Endpoints</b></summary>

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/v1/route` | Sub-ms cost-aware gateway selection |
| `POST` | `/v1/orchestrate/execute` | Atomic authorize + capture + shadow evaluation |
| `POST` | `/v1/ai/apply-rule` | Proof-verified AI routing rule hot-reload (`200` / `422`) |
| `POST` | `/v1/ai/rollback-rule` | Instant one-click rollback of an active AI rule |
| `GET` | `/v1/ai/active-rules` | Inspect live hot-path rule version & active gateways |
| `GET` | `/v1/state` | Inspect registered gateway profiles & MDR rates |
| `GET` | `/metrics` | Prometheus text exposition telemetry |

</details>

---

## 👤 Author & License

<div align="center">

Built with ⚡ by **Rajnish Kumar** — Creator & Developer of **Rautiq Pay**

[![GitHub](https://img.shields.io/badge/GitHub-rajnishkumar--18-181717?style=for-the-badge&logo=github)](https://github.com/rajnishkumar-18)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Rajnish%20Kumar-0A66C2?style=for-the-badge&logo=linkedin)](https://www.linkedin.com/in/rajnish-kumar-8a57b42ab/)

---

*Copyright © 2026 **Rajnish Kumar (Rautiq Pay)**. All Rights Reserved.*  
*Unauthorized copying, redistribution, or commercial use is strictly governed by the [LICENSE](./LICENSE) file.*

</div>