# Rautiq — Autonomous AI Payment Router (`v2.4.0`)

**Rautiq** is a next-generation, self-healing, predictive payment orchestration engine built to maximize authorization rates, slash MDR & FX fees, and enforce a Zero-PAN PCI-DSS security boundary across fiat, AI microtransaction, and regulated stablecoin rails.

---

## Core Innovations

1. **Predictive Pre-Failure Radar (`predictive_radar.py`)**
   - Tracks dual-timescale EWMA latency creep (detecting +50ms degradation before the first transaction fails), timeout micro-signals (`504`, `U30`, `Z9`), and issuer bank maintenance windows at `(gateway, payment_method, issuer_bank)` granularity.
   - Includes a **High-Value GMV Shield** that routes large orders away from degrading acquirers while sending 5% low-value canary probes to detect recovery.

2. **Contextual Bandits + ONNX Success Priors (`bandit_engine.py`)**
   - Live-switchable **Contextual Linear Thompson Sampling** and **LinUCB** policies optimizing a net-margin reward function balancing authorization probability, MDR fees, latency penalties, and predictive failure risk.
   - Features a **5% Capped Thompson Sampling Cold-Start Guardrail** for newly onboarded gateways and hierarchical Card BIN fallback tables.

3. **Autonomous Self-Healing Cascade & Zero-PAN Vault (`cascade_engine.py`, `vault_proxy.py`, `security.py`)**
   - **Pure ASGI Zero-PAN Guardrail:** Blocks raw card numbers (Luhn-validated PANs) and CVVs at the network boundary (`400 PCI_DSS_VIOLATION`).
   - **Hard vs. Soft Decline Split:** Immediately halts on hard declines (`INSUFFICIENT_FUNDS`, `INVALID_PIN`) to protect merchant fraud scores; silently rewrites payloads and cascades across backup acquirers with idempotency protection on soft declines (`504`, `ISSUER_TIMEOUT`).
   - Includes live **Stripe** and **Razorpay** Test Mode connectors alongside Basis Theory / Evervault outbound tokenization proxy support.

4. **LLM Merchant Co-Pilot & Sub-0.1ms Policy Store (`copilot_agent.py`)**
   - Control-plane FinOps agent powered by **Gemini 2.5 Flash** (with deterministic fallback) that diagnoses conversion drops in plain English and compiles natural-language rules into deterministic sub-0.1ms hot-path guardrails upon merchant approval.

5. **Next-Gen Commerce Rails (`nextgen_rails.py`)**
   - **AI-to-AI Microtransactions (`ai_micro_rail`):** Routes sub-Rs 50 autonomous agent API/compute payments onto a 0.15% flat metered batch rail, eliminating fixed card gateway fees.
   - **Hybrid Fiat vs. Regulated USDC (`usdc_rail`):** Compares cross-border card + FX spread markups against regulated 0.40% T+0 USDC L2 settlement in real time.

6. **Enterprise Rust Hot-Path Sidecar & RBI Mumbai Production Stack (`rust-router/`, `deploy/`)**
   - Standalone `axum` + `tokio` Rust hot-path router delivering sub-millisecond decision latency, paired with Redpanda/Kafka event streaming and `ap-south-1` (Mumbai) Kubernetes manifests.

---

## Repository Structure

```text
rautiq-router/
├── backend/app/
│   ├── main.py              # FastAPI v2.4 control & routing API
│   ├── security.py          # Pure ASGI Zero-PAN PCI-DSS guardrail
│   ├── predictive_radar.py  # EWMA latency-creep & bank maintenance detector
│   ├── bandit_engine.py     # Contextual Thompson Sampling + LinUCB + GMV Shield
│   ├── cascade_engine.py    # Idempotent hard/soft decline self-healing cascade
│   ├── vault_proxy.py       # Basis Theory / Evervault tokenization proxy
│   ├── connectors.py        # Live Stripe & Razorpay Test Mode connectors
│   ├── copilot_agent.py     # Gemini FinOps Co-Pilot & sub-0.1ms policy compiler
│   ├── nextgen_rails.py     # AI microtransaction & Fiat/USDC cross-border engine
│   ├── circuit_breaker.py   # 30s sliding-window circuit breaker + canary probes
│   ├── onnx_scorer.py       # ONNX Runtime authorization probability scorer
│   └── db.py                # Upstash Redis Lua + Neon PostgreSQL persistence
├── rust-router/             # Sub-millisecond Rust (Axum) hot-path sidecar
├── simulator/dashboard.py   # 4-Tab Streamlit Command Center & Chaos Console
├── deploy/                  # Docker Compose + Mumbai (ap-south-1) K8s manifests
└── scripts/                 # Concurrent p50/p95/p99 latency benchmark tool

## Verified Benchmarks (Local Stress & Concurrency)

Measured locally against a single FastAPI Uvicorn worker (`:8000`) + Rust Axum `--release` hot-path sidecar (`:8080`) backed by cloud Upstash Redis and Neon PostgreSQL.

| Benchmark Suite | Load Profile | Observed Result | Error Rate |
| :--- | :--- | :--- | :--- |
| **Baseline Routing (`POST /v1/route`)** | 50 concurrent users, 30s (`5,998` reqs via Locust) | `202.37 req/s` avg (`296.00 req/s` peak), `p50: 140 ms`, `p95: 530 ms`, `p99: 800 ms` | `0.00%` (`0` fails) |
| **Atomic Idempotency Storm (`POST /v1/route`)** | 50 parallel requests on identical `Idempotency-Key` | `821.0 ms` total burst, `200 OK: 50`, `1` deterministic gateway (`cashfree`), `0` split-brain decisions | `0.00%` (`0` fails) |

## Smart Payment Recovery (Step 4C)

Built-in resilience layer in `backend/app/recovery_engine.py`, `backend/app/main.py`, and `sdk/rautiq.js` to recover soft payment failures without introducing duplicate-charge risks:

* **Soft vs. Hard Decline Classification:** Blocks automatic retries on customer-side hard declines (`insufficient_funds`, invalid CVV/PIN, expired card, user cancellation) while permitting recovery on recoverable bank/gateway/network glitches.
* **Silent In-Checkout Failover (`POST /v1/recover-pay`):** Automatically records the failing gateway/BIN pair in the circuit breaker, syncs health state to the Rust sidecar, and launches an alternate healthy gateway session (Razorpay <-> Cashfree) without reloading checkout.
* **1-Click Drop-Off Recovery (`POST /v1/recovery-link`, `GET /recover/{token}`):** Captures checkout abandonments and generates time-bound (15-min TTL) recovery URLs with WhatsApp-ready messages pre-routed to a healthy backup gateway.

### Sandbox Verification Checkpoints
* **Hard Decline Guard:** Verified `HARD_DECLINED_NO_RETRY` on simulated `insufficient_funds` decline (`200 OK`, zero retry).
* **Soft Decline Failover:** Verified live Razorpay soft decline triggering `RECOVERING` with an active Cashfree v3 checkout session.
* **End-to-End Browser Flow:** Verified live checkout modal switching and 1-click `/recover/{token}` backup checkout rendering (`200 OK`) via `sdk/demo-checkout.html`.

## Signed Webhooks, Live Reconciliation & Double-Capture Guard

Rautiq closes the payment loop with server-to-server webhook verification so checkout state and AI routing never rely solely on browser callbacks:

- **Cryptographic Verification & Replay Defense:** Raw-body HMAC-SHA256 verification for Razorpay (`POST /v1/webhooks/razorpay` via `X-Razorpay-Signature`) and Cashfree (`POST /v1/webhooks/cashfree` via `x-webhook-signature` + `x-webhook-timestamp` `?300s` replay window).
- **Atomic Event Deduplication:** Dual-layer dedupe using Upstash Redis (`SET NX`) + PostgreSQL `webhook_events` primary-key enforcement.
- **Cross-Attempt Double-Capture Guard:** Serializes sibling failover attempts (e.g., `ord_123` and `ord_123_r1`) using `pg_advisory_xact_lock` on `base_order_id`. If a late webhook captures a second attempt after failover already succeeded, Rautiq flags `DUPLICATE_CAPTURE_REFUND_REQUIRED`, records an alert in `duplicate_capture_alerts`, and triggers the auto-refund hook (`GET /v1/reconciliation/status`).
- **Closed-Loop Bandit & Rust Sync:** Verified `captured` and `failed` ground-truth outcomes directly update Thompson Sampling rewards, Predictive Radar, Circuit Breaker, and the Rust (`:8080`) hot-path sidecar.
- **Verified E2E Suite:** `python scripts/test_webhooks_e2e.py` (6/6 tests passing against live PostgreSQL ? invalid signature `401`, replay window `401`, failover capture sync, idempotent duplicate ignore, cross-attempt double-capture auto-refund queue, and failure penalty sync).

## MDR & Cost-Aware Multi-Objective Routing

Rautiq's Rust Axum hot-path router (`rust-router/src/main.rs`) balances success rate, failure risk, and payment-rail cost in sub-millisecond decisions:

- **Payment-Method & Ticket-Size Scoring:** Adjusts effective MDR by rail (`UPI`, `RUPAY`, `CARD`, `NETBANKING`) and scales cost sensitivity with transaction ticket size while protecting high-value GMV against elevated gateway risk.
- **Fee & Savings Telemetry:** Returns `effective_mdr_rate`, `estimated_fee_inr`, and `estimated_savings_inr` (`~0.15ms` hot-path decision latency) via `rust_client.py` and `/v1/route`.
- **Verified E2E Suite:** `python scripts/test_cost_routing_e2e.py` (3/3 tests passing).

## Dynamic Merchant Rule Engine (Hot-Reload)

Rautiq supports zero-downtime routing policy changes synced across FastAPI, Redis, and the Rust hot-path sidecar:

- **Hot-Reload Rule APIs:** `GET /v1/rules`, `POST /v1/rules`, `POST /v1/rules/reload`, and `DELETE /v1/rules/{rule_id}` with versioned snapshots persisted in Redis (`rautiq:rules:snapshot:v1`).
- **Rich Match Predicates:** Supports `BLOCK_GATEWAY` and `PREFER_GATEWAY` actions filtered by `min_amount`, `max_amount`, `max_mdr`, `payment_method`, `issuer_bank`, `bin_prefix`, and `priority`.
- **Rust Hot-Path Enforcement:** Syncs active rule updates live to `POST /v1/sync-rules` on `:8080` so sub-millisecond routing decisions (`~0.79ms`) reflect policy changes immediately without restarts.
- **Verified E2E Suite:** `python scripts/test_rule_engine_e2e.py` (5/5 tests passing with live Redis hot-reload and Rust enforcement).

## Automated Settlement Reconciliation & MDR Fee-Leak Detector

Rautiq audits both live PostgreSQL transaction ledgers and uploaded gateway settlement CSVs to detect silent revenue leakage:

- **Live Ledger Audit (`GET /v1/audit/settlement-live`):** Aggregates captured GMV, contracted MDR vs. optimal routing headroom, recoverable soft-decline revenue, stale `PROCESSING` orders, and pending double-capture refund exposure directly from PostgreSQL.
- **Settlement CSV Reconciliation (`POST /v1/audit/settlement-csv`):** Cross-checks gateway payout rows against contracted MDR + 18% GST schedules and `payment_transactions` to flag MDR overcharges, net payout short-settlements, orphan settlements, and unsettled captured orders (`missing_payouts`).
- **Persistent Audit Trail (`GET /v1/audit/history`):** Persists every reconciliation run into `settlement_audit_runs` for FinOps dispute tracking.
- **Verified E2E Suite:** `python scripts/test_settlement_audit_e2e.py` (5/5 tests passing against live PostgreSQL).

## FinOps Control Plane Dashboard (`simulator/dashboard.py`)

The 6-tab Streamlit operator console connects directly to the FastAPI control plane (`API_URL`):

1. **Live Chaos & Predictive Radar** ? Real-time gateway SR/latency telemetry and pre-failure risk triggers.
2. **Autonomous Self-Healing Lab** ? Live cascade recovery execution and attempt logs.
3. **LLM Merchant Co-Pilot** ? Natural-language diagnostics and policy compiler.
4. **Dynamic Rules (Hot-Reload)** ? Zero-downtime rule creation, Redis/Rust hot-reload, and deletion.
5. **Webhooks & Double-Capture Guard** ? Signed webhook event monitor and duplicate-capture auto-refund queue.
6. **Settlement & Fee-Leak Audit** ? Live PostgreSQL ledger exposure audit, payout CSV reconciliation, and persisted audit history.

? 2026 Rajnish Kumar. All Rights Reserved ? Open for Portfolio & Technical Evaluation Only.
