# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import os
from typing import Dict, List, Optional, Tuple
import httpx

RUST_ROUTER_URL = os.getenv("RUST_ROUTER_URL", "http://127.0.0.1:8080")


async def get_rust_gateway_order(
    order_id: str,
    amount_inr: float,
    bin_prefix: str = "411111",
    allowed_gateways: Optional[List[str]] = None,
) -> Tuple[List[str], Dict]:
    """Rust sidecar se sub-ms gateway order leta hai; fail hone par Fail-Open default deta hai."""
    defaults = allowed_gateways or ["razorpay", "cashfree"]
    payload = {
        "transaction_id": order_id,
        "amount": float(amount_inr),
        "currency": "INR",
        "payment_method": "CARD" if bin_prefix else "UPI",
        "issuer_bank": "UNKNOWN",
        "card_bin": bin_prefix,
        "allowed_gateways": defaults,
    }
    try:
        async with httpx.AsyncClient(timeout=0.15) as client:
            res = await client.post(f"{RUST_ROUTER_URL}/v1/route", json=payload)
            if res.status_code == 200:
                data = res.json()
                ordered: List[str] = []
                selected = data.get("selected_gateway")
                if selected:
                    ordered.append(selected)
                for fb in data.get("fallback_gateways", []):
                    if fb not in ordered:
                        ordered.append(fb)
                for gw in defaults:
                    if gw not in ordered:
                        ordered.append(gw)
                return ordered, {
                    "routing_engine": data.get("engine", "rust-axum-hotpath"),
                    "routing_latency_ms": data.get("decision_latency_ms"),
                    "routing_strategy": data.get("routing_strategy"),
                }
    except Exception:
        pass

    # Fail-Open: Rust band ya slow ho toh checkout nahi rukega
    return defaults, {
        "routing_engine": "python-failopen-fallback",
        "routing_latency_ms": None,
        "routing_strategy": "FAIL_OPEN_DEFAULT",
    }


async def sync_gateway_health_to_rust(
    gateway: str,
    circuit_open: bool,
    pre_failure_risk: float,
) -> None:
    """Gateway soft-fail hone par Rust sidecar ka circuit breaker turant update karta hai."""
    try:
        async with httpx.AsyncClient(timeout=0.2) as client:
            await client.post(
                f"{RUST_ROUTER_URL}/v1/sync-state",
                json={
                    "gateway": gateway,
                    "circuit_open": circuit_open,
                    "pre_failure_risk": pre_failure_risk,
                },
            )
    except Exception:
        pass