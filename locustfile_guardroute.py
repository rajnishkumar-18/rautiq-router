# Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
# Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

﻿# locustfile_guardroute.py

import random
import uuid
from locust import FastHttpUser, between, task


class GuardRouteUser(FastHttpUser):
    """Full-suite load test covering unified orchestrator, DashMap FSM, AI verifier, shadow mode, and metrics."""

    wait_time = between(0.01, 0.05)

    @task(4)
    def test_unified_orchestrator(self):
        tx_id = f"tx-orch-{uuid.uuid4().hex[:10]}"
        payload = {
            "transaction_id": tx_id,
            "amount": random.choice([1500.0, 5000.0, 10000.0, 25000.0]),
            "idempotency_key": f"idem-{tx_id}",
            "payment_method": random.choice(["UPI", "CARD", "RUPAY"]),
            "issuer_bank": random.choice(["HDFC", "ICICI", "SBI"]),
            "simulated_decline_code": random.choice([None, None, None, "91", "43"]),
        }
        self.client.post("/v1/orchestrate/execute", json=payload, name="/v1/orchestrate/execute")

    @task(3)
    def test_cost_aware_route(self):
        tx_id = f"tx-rt-{uuid.uuid4().hex[:10]}"
        payload = {
            "transaction_id": tx_id,
            "amount": random.choice([250.0, 1500.0, 7500.0, 30000.0]),
            "currency": "INR",
            "payment_method": random.choice(["UPI", "CARD", "RUPAY", "NETBANKING"]),
            "issuer_bank": random.choice(["HDFC", "ICICI", "SBI", "AXIS"]),
        }
        self.client.post("/v1/route", json=payload, name="/v1/route")

    @task(2)
    def test_smart_decline_router(self):
        code = random.choice(["51", "91", "14", "43", "UNKNOWN_99"])
        payload = {
            "decline_code": code,
            "current_attempt": random.randint(0, 2),
            "max_retries": 2,
            "current_gateway": "razorpay",
            "fallback_gateway": "cashfree",
        }
        self.client.post("/v1/decline/decide", json=payload, name="/v1/decline/decide")

    @task(2)
    def test_proof_carrying_verifier(self):
        payload = {
            "rule_id": f"rule-{uuid.uuid4().hex[:6]}",
            "decline_code": "91",
            "proposed_category": "SoftDecline",
            "proposed_action": {
                "SwitchGateway": {
                    "fallback_gateway": "cashfree",
                    "delay_ms": 250,
                }
            },
            "max_retries": 2,
            "proof_witness": "iso8583-soft-timeout-policy-v1",
        }
        self.client.post("/v1/ai/verify-rule", json=payload, name="/v1/ai/verify-rule")

    @task(2)
    def test_shadow_mode_evaluator(self):
        payload = {
            "transaction_id": f"tx-sh-{uuid.uuid4().hex[:10]}",
            "amount": random.choice([2000.0, 10000.0, 25000.0]),
            "baseline_gateway": "razorpay",
            "baseline_mdr": 0.0200,
            "baseline_sr": 0.945,
            "candidate_gateway": "hdfc_direct",
            "candidate_mdr": 0.0120,
            "candidate_sr": 0.960,
            "candidate_risk_score": 0.10,
            "candidate_circuit_open": False,
        }
        self.client.post("/v1/shadow/evaluate", json=payload, name="/v1/shadow/evaluate")

    @task(1)
    def test_state_machine_and_double_capture_guard(self):
        tx_id = f"tx-sm-{uuid.uuid4().hex[:10]}"

        self.client.post(
            "/v1/payments/transition",
            json={
                "transaction_id": tx_id,
                "amount": 1500.0,
                "idempotency_key": f"auth-{tx_id}",
                "event": {"Authorize": {"gateway": "razorpay"}},
            },
            name="/v1/payments/transition [Authorize]",
        )

        self.client.post(
            "/v1/payments/transition",
            json={
                "transaction_id": tx_id,
                "amount": 1500.0,
                "idempotency_key": f"cap-{tx_id}",
                "event": {"Capture": {"gateway": "razorpay"}},
            },
            name="/v1/payments/transition [Capture]",
        )

        with self.client.post(
            "/v1/payments/transition",
            json={
                "transaction_id": tx_id,
                "amount": 1500.0,
                "idempotency_key": f"dup-{tx_id}",
                "event": {"Capture": {"gateway": "razorpay"}},
            },
            name="/v1/payments/transition [DoubleCaptureGuard]",
            catch_response=True,
        ) as resp:
            if resp.status_code == 409:
                resp.success()
            else:
                resp.failure(f"Expected 409 DoubleCaptureBlocked, got {resp.status_code}")

    @task(1)
    def test_prometheus_metrics(self):
        self.client.get("/metrics", name="/metrics")
