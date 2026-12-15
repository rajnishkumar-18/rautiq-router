# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
"""
End-to-End Verification for Option 2: Cost-Aware Multi-Objective Rust Routing.
"""
import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.app.rust_client import get_rust_gateway_order, sync_gateway_health_to_rust

RUST_URL = os.getenv("RUST_ROUTER_URL", "http://127.0.0.1:8080")


def wait_for_rust(timeout_sec: float = 15.0) -> bool:
    deadline = time.time() + timeout_sec
    with httpx.Client(timeout=0.5) as client:
        while time.time() < deadline:
            try:
                r = client.get(f"{RUST_URL}/health")
                if r.status_code == 200:
                    return True
            except Exception:
                time.sleep(0.25)
    return False


async def run_async_checks() -> None:
    async with httpx.AsyncClient(timeout=1.0) as client:
        for gw, sr in [("cashfree", 0.945), ("razorpay", 0.945)]:
            await client.post(
                f"{RUST_URL}/v1/sync-state",
                json={"gateway": gw, "prior_sr": sr, "pre_failure_risk": 0.0, "circuit_open": False},
            )

        res = await client.post(
            f"{RUST_URL}/v1/route",
            json={
                "transaction_id": "tx_cost_50k_card",
                "amount": 50000.0,
                "currency": "INR",
                "payment_method": "CARD",
                "issuer_bank": "ICICI",
                "card_bin": "411111",
                "allowed_gateways": ["razorpay", "cashfree"],
            },
        )
        assert res.status_code == 200, res.text
        d = res.json()
        assert d["selected_gateway"] == "cashfree", f"Expected cashfree on lower MDR, got {d}"
        assert d["estimated_savings_inr"] == 125.0, f"Expected ?125.0 savings, got {d}"
        print(
            f"[PASS 1/3] High-ticket ?50,000 CARD picked {d['selected_gateway']} "
            f"(eff_mdr={d['effective_mdr_rate']}, fee=?{d['estimated_fee_inr']}, saved=?{d['estimated_savings_inr']})"
        )

        await sync_gateway_health_to_rust("cashfree", False, 0.90)
        res2 = await client.post(
            f"{RUST_URL}/v1/route",
            json={
                "transaction_id": "tx_cost_50k_risk_shift",
                "amount": 50000.0,
                "currency": "INR",
                "payment_method": "CARD",
                "issuer_bank": "ICICI",
                "card_bin": "411111",
                "allowed_gateways": ["razorpay", "cashfree"],
            },
        )
        assert res2.status_code == 200, res2.text
        d2 = res2.json()
        assert d2["selected_gateway"] == "razorpay", f"Expected risk shift to razorpay, got {d2}"
        print(f"[PASS 2/3] High-risk gateway bypassed -> shifted ?50,000 order to {d2['selected_gateway']}")

        await client.post(
            f"{RUST_URL}/v1/sync-state",
            json={"gateway": "cashfree", "prior_sr": 0.945, "pre_failure_risk": 0.0, "circuit_open": False},
        )

    order, meta = await get_rust_gateway_order(
        order_id="tx_py_client_cost",
        amount_inr=25000.0,
        bin_prefix="511111",
        allowed_gateways=["razorpay", "cashfree"],
        payment_method="CARD",
    )
    assert len(order) == 2 and set(order) == {"razorpay", "cashfree"}, f"Unexpected gateway order: {order}"
    assert meta.get("estimated_savings_inr") == 62.5, f"Expected ?62.5 savings meta, got {meta}"
    print(f"[PASS 3/3] Python rust_client returned cost telemetry: order={order}, meta={meta}")


def main() -> None:
    spawned = None
    if not wait_for_rust(timeout_sec=1.0):
        bin_path = ROOT / "rust-router" / "target" / "debug" / ("rautiq-rust-hotpath.exe" if os.name == "nt" else "rautiq-rust-hotpath")
        if bin_path.exists():
            spawned = subprocess.Popen([str(bin_path)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        else:
            spawned = subprocess.Popen(
                ["cargo", "run", "--manifest-path", str(ROOT / "rust-router" / "Cargo.toml")],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        assert wait_for_rust(timeout_sec=25.0), "Rust hot-path sidecar did not become healthy in time"

    try:
        asyncio.run(run_async_checks())
        print("\nALL 3 OPTION-2 COST-AWARE ROUTING TESTS PASSED!")
    finally:
        if spawned is not None:
            spawned.terminate()
            spawned.wait(timeout=5)


if __name__ == "__main__":
    main()
