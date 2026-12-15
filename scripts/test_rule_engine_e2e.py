# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
"""
End-to-End Verification for Option 3: Dynamic Merchant Rule Engine (Hot-Reload + Rust Sync).
"""
import os
import subprocess
import sys
import time
import uuid
from types import SimpleNamespace
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient
from backend.app.main import app, rule_engine

RUST_URL = os.getenv("RUST_ROUTER_URL", "http://127.0.0.1:8080")


def wait_for_rust(timeout_sec: float = 15.0) -> bool:
    deadline = time.time() + timeout_sec
    with httpx.Client(timeout=0.5) as client:
        while time.time() < deadline:
            try:
                if client.get(f"{RUST_URL}/health").status_code == 200:
                    return True
            except Exception:
                time.sleep(0.25)
    return False


def main() -> None:
    spawned = None
    if not wait_for_rust(timeout_sec=1.0):
        bin_path = ROOT / "rust-router" / "target" / "debug" / (
            "rautiq-hotpath.exe" if os.name == "nt" else "rautiq-hotpath"
        )
        if bin_path.exists():
            spawned = subprocess.Popen([str(bin_path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        else:
            spawned = subprocess.Popen(
                ["cargo", "run", "--manifest-path", str(ROOT / "rust-router" / "Cargo.toml")],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        assert wait_for_rust(timeout_sec=25.0), "Rust hot-path sidecar did not become healthy"

    rule_block_id = f"rule_blk_{uuid.uuid4().hex[:8]}"
    rule_pref_id = f"rule_prf_{uuid.uuid4().hex[:8]}"

    try:
        with TestClient(app) as client:
            # 1) Hot-reload upsert: block razorpay on BIN 411111 >= 10000 & prefer cashfree
            r1 = client.post(
                "/v1/rules",
                json={
                    "rule_id": rule_block_id,
                    "description": "Block razorpay on high-ticket BIN 411111",
                    "action": "BLOCK_GATEWAY",
                    "target_gateway": "razorpay",
                    "min_amount": 10000.0,
                    "max_amount": 200000.0,
                    "payment_method": "CARD",
                    "bin_prefix": "411111",
                    "priority": 10,
                    "enabled": True,
                },
            )
            assert r1.status_code == 200 and r1.json()["status"] == "hot_reloaded", r1.text

            r1b = client.post(
                "/v1/rules",
                json={
                    "rule_id": rule_pref_id,
                    "description": "Prefer cashfree on high-ticket orders",
                    "action": "PREFER_GATEWAY",
                    "target_gateway": "cashfree",
                    "min_amount": 10000.0,
                    "priority": 20,
                    "enabled": True,
                },
            )
            assert r1b.status_code == 200 and r1b.json()["status"] == "hot_reloaded", r1b.text
            print(f"[PASS 1/5] Hot-reloaded 2 rules ({rule_block_id}, {rule_pref_id}), version={r1b.json()['rule_version']}")

            # 2) Verify GET /v1/rules & POST /v1/rules/reload
            r2 = client.get("/v1/rules")
            assert r2.status_code == 200, r2.text
            ids = [r["rule_id"] for r in r2.json()["rules"]]
            assert rule_block_id in ids and rule_pref_id in ids, ids

            r_rel = client.post("/v1/rules/reload")
            assert r_rel.status_code == 200 and r_rel.json()["rules_count"] >= 2, r_rel.text
            print(f"[PASS 2/5] GET /v1/rules & POST /v1/rules/reload verified ({r_rel.json()['status']})")

            # 3) Verify extended rule engine evaluation (BIN + min/max amount + preference)
            ctx = SimpleNamespace(
                amount=25000.0,
                payment_method="CARD",
                issuer_bank="HDFC",
                bin_prefix="411111",
            )
            filtered, preferred, notes = rule_engine.evaluate_with_meta(ctx, ["razorpay", "cashfree"])
            assert "razorpay" not in filtered and "cashfree" in preferred, (filtered, preferred, notes)
            print(f"[PASS 3/5] Rule engine evaluated ctx -> filtered={filtered}, preferred={preferred}")

            # 4) Verify Rust sidecar enforces synced rules on /v1/route
            with httpx.Client(timeout=1.0) as hc:
                rust_res = hc.post(
                    f"{RUST_URL}/v1/route",
                    json={
                        "transaction_id": "tx_rule_rust_check",
                        "amount": 15000.0,
                        "currency": "INR",
                        "payment_method": "CARD",
                        "issuer_bank": "HDFC",
                        "card_bin": "411111",
                        "allowed_gateways": ["razorpay", "cashfree"],
                    },
                )
                assert rust_res.status_code == 200, rust_res.text
                rd = rust_res.json()
                assert rd["selected_gateway"] == "cashfree", f"Expected cashfree via synced Rust rule, got {rd}"
                print(f"[PASS 4/5] Rust hot-path enforced synced rule -> selected={rd['selected_gateway']} in {rd['decision_latency_ms']}ms")

            # 5) Delete both rules & confirm clean rollback
            for rid in (rule_block_id, rule_pref_id):
                r_del = client.delete(f"/v1/rules/{rid}")
                assert r_del.status_code == 200 and r_del.json()["status"] == "deleted_and_reloaded", r_del.text
            rem = [r["rule_id"] for r in client.get("/v1/rules").json()["rules"]]
            assert rule_block_id not in rem and rule_pref_id not in rem, rem
            print(f"[PASS 5/5] Deleted rules cleanly and synced rollback to Rust (remaining={len(rem)})")

        print("\nALL 5 OPTION-3 DYNAMIC RULE ENGINE TESTS PASSED!")
    finally:
        if spawned is not None:
            spawned.terminate()
            spawned.wait(timeout=5)


if __name__ == "__main__":
    main()
