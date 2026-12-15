# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import asyncio
import os
from typing import Any, Dict, List, Optional

import httpx

from backend.app.db import StateStore
from backend.app.rust_client import get_rust_gateway_order, sync_gateway_health_to_rust
from backend.gateways.real_adapters import (
    MAX_RETRY_ATTEMPTS,
    HardDeclineError,
    SoftGatewayError,
    create_cashfree_order,
    create_razorpay_order,
)


async def execute_live_payment(
    store: StateStore,
    order_id: str,
    idempotency_key: str,
    amount_inr: float,
    bin_prefix: str = "ALL",
    mcc: str = "5411",
    preferred_gateways: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Redis lock + BIN circuit breaker + max 2 retries auto-failover."""
    if not await store.acquire_idempotency_lock(idempotency_key, ttl_seconds=30):
        return {"status": "DUPLICATE_BLOCKED", "order_id": order_id}

    base_candidates = preferred_gateways or ["razorpay", "cashfree"]
    candidates, rust_meta = await get_rust_gateway_order(
    order_id=order_id,
    amount_inr=amount_inr,
    bin_prefix=bin_prefix,
    allowed_gateways=base_candidates,

    )

    # Jis gateway par is 6-digit BIN ke 3+ soft failures aaye hon, use skip karo
    healthy = [
        gw for gw in candidates if not await store.is_gateway_tripped(gw, bin_prefix)
    ]
    route_order = (healthy or candidates)[:MAX_RETRY_ATTEMPTS]

    last_error = "No healthy gateway available"
    attempts = 0

    for gw in route_order:
        attempts += 1
        try:
            if gw == "razorpay":
                res = await create_razorpay_order(order_id, amount_inr)
            elif gw == "cashfree":
                res = await create_cashfree_order(order_id, amount_inr)
            else:
                continue

            await store.create_payment_transaction(
                tx_id=order_id,
                idempotency_key=idempotency_key,
                amount_inr=amount_inr,
                selected_gateway=gw,
                bin_prefix=bin_prefix,
                mcc=mcc,
                gateway_order_id=str(res["gateway_order_id"]),
                status="PROCESSING",
            )
            return {
                "status": "PROCESSING",
                "order_id": order_id,
                "gateway": gw,
                "gateway_order_id": res["gateway_order_id"],
                "payment_session_id": res.get("payment_session_id"),
                "attempts": attempts,
                "failover_triggered": attempts > 1,
                **rust_meta,
            }

        except SoftGatewayError as exc:
            # Timeout ya 5xx error par agle gateway par silently switch karo
            last_error = str(exc)
            await store.record_gateway_failure(gw, bin_prefix)
            asyncio.create_task(sync_gateway_health_to_rust(gw, True, 0.95))
            continue
           

        except HardDeclineError as exc:
            # 4xx / invalid card par bilkul retry mat karo
            await store.create_payment_transaction(
                tx_id=order_id,
                idempotency_key=idempotency_key,
                amount_inr=amount_inr,
                selected_gateway=gw,
                bin_prefix=bin_prefix,
                mcc=mcc,
                status="FAILED",
            )
            await store.update_payment_status_locked(
                order_id, "FAILED", error_reason=str(exc)
            )
            return {
                "status": "HARD_DECLINED",
                "order_id": order_id,
                "gateway": gw,
                "reason": str(exc),
                "attempts": attempts,
            }

    # Agar dono allowed attempts soft error se fail ho jayein
    await store.create_payment_transaction(
        tx_id=order_id,
        idempotency_key=idempotency_key,
        amount_inr=amount_inr,
        selected_gateway=route_order[-1],
        bin_prefix=bin_prefix,
        mcc=mcc,
        status="FAILED",
    )
    await store.update_payment_status_locked(
        order_id, "FAILED", error_reason=last_error
    )
    return {
        "status": "FAILED",
        "order_id": order_id,
        "reason": last_error,
        "attempts": attempts,
    }


async def _fetch_gateway_status(
    gateway: str, tx_id: str, gateway_order_id: str
) -> Optional[str]:
    """Gateway API se stuck order ka asli status puchta hai."""
    async with httpx.AsyncClient(timeout=5.0) as client:
        if gateway == "razorpay" and gateway_order_id:
            res = await client.get(
                f"https://api.razorpay.com/v1/orders/{gateway_order_id}",
                auth=(
                    os.getenv("RAZORPAY_KEY_ID", ""),
                    os.getenv("RAZORPAY_KEY_SECRET", ""),
                ),
            )
            if res.status_code == 200 and res.json().get("status") == "paid":
                return "SUCCESS"

        elif gateway == "cashfree":
            res = await client.get(
                f"https://sandbox.cashfree.com/pg/orders/{tx_id}",
                headers={
                    "x-client-id": os.getenv("CASHFREE_APP_ID", ""),
                    "x-client-secret": os.getenv("CASHFREE_SECRET_KEY", ""),
                    "x-api-version": "2023-08-01",
                },
            )
            if res.status_code == 200:
                status = res.json().get("order_status")
                if status == "PAID":
                    return "SUCCESS"
                if status in ("EXPIRED", "TERMINATED"):
                    return "FAILED"
    return None


async def sync_pending_orders_worker(store: StateStore, interval_sec: int = 30) -> None:
    """Har 30 second mein atke hue PROCESSING orders ka status sync karta hai."""
    while True:
        try:
            if store.pg_pool:
                async with store.pg_pool.acquire() as conn:
                    pending = await conn.fetch(
                        """
                        SELECT id, selected_gateway, gateway_order_id
                        FROM payment_transactions
                        WHERE status = 'PROCESSING'
                          AND created_at < NOW() - INTERVAL '30 seconds'
                        LIMIT 20
                        """
                    )
                for row in pending:
                    real_status = await _fetch_gateway_status(
                        row["selected_gateway"], row["id"], row["gateway_order_id"] or ""
                    )
                    if real_status:
                        await store.update_payment_status_locked(row["id"], real_status)
        except Exception:
            pass
        await asyncio.sleep(interval_sec)