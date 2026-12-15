# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import asyncio
import secrets
import time
from typing import Any, Dict, List, Optional, Tuple

from backend.app.db import StateStore
from backend.app.live_orchestrator import execute_live_payment
from backend.app.rust_client import sync_gateway_health_to_rust

SUPPORTED_LIVE_GATEWAYS = ["razorpay", "cashfree"]
RECOVERY_TTL_SEC = 900  # 15 minutes

# Hard declines: customer/card side issues — kabhi blind auto-retry mat karo
HARD_DECLINE_KEYWORDS = (
    "insufficient",
    "wrong_pin",
    "incorrect_pin",
    "wrong pin",
    "incorrect pin",
    "invalid_cvv",
    "invalid cvv",
    "expired",
    "invalid_card",
    "invalid card",
    "fraud",
    "risk_check",
    "risk_blocked",
    "user_cancelled",
    "payment_cancelled",
    "cancelled by user",
    "limit_exceeded",
    "limit exceeded",
    "stolen_card",
    "lost_card",
)

SOFT_DECLINE_SOURCES = {"bank", "gateway", "internal", "network"}
SOFT_DECLINE_REASONS = {
    "payment_failed",
    "gateway_error",
    "bank_technical_error",
    "issuer_unavailable",
    "timeout",
    "server_error",
    "network_error",
    "bank_down",
    "issuer_down",
}

_recovery_sessions: Dict[str, Dict[str, Any]] = {}


def classify_checkout_decline(
    error_code: str = "",
    error_reason: str = "",
    error_source: str = "",
    error_description: str = "",
) -> Tuple[str, str]:
    code = (error_code or "").strip().lower()
    reason = (error_reason or "").strip().lower()
    source = (error_source or "").strip().lower()
    desc = (error_description or "").strip().lower()
    combined = f"{code} {reason} {desc}"

    for kw in HARD_DECLINE_KEYWORDS:
        if kw in combined:
            return (
                "HARD",
                f"Hard decline detected ({kw}) — auto-failover blocked to prevent duplicate risk.",
            )

    if source in SOFT_DECLINE_SOURCES or reason in SOFT_DECLINE_REASONS:
        return (
            "SOFT",
            f"Recoverable {source or 'gateway'} soft decline ({reason or code}) — switching gateway.",
        )

    return (
        "SOFT",
        "Recoverable checkout decline — switching to alternate healthy gateway.",
    )


def create_recovery_link_session(
    order_id: str,
    amount_inr: float,
    bin_prefix: str = "411111",
    mcc: str = "5411",
    failed_gateways: Optional[List[str]] = None,
    base_url: str = "http://127.0.0.1:8000",
) -> Dict[str, Any]:
    token = f"rec_{secrets.token_urlsafe(10)}"
    now = time.time()
    failed = [g.lower() for g in (failed_gateways or [])]
    preferred = [g for g in SUPPORTED_LIVE_GATEWAYS if g not in failed] or list(
        SUPPORTED_LIVE_GATEWAYS
    )

    session = {
        "token": token,
        "order_id": order_id,
        "amount_inr": amount_inr,
        "bin_prefix": bin_prefix,
        "mcc": mcc,
        "failed_gateways": failed,
        "preferred_gateways": preferred,
        "status": "PENDING",
        "created_at": now,
        "expires_at": now + RECOVERY_TTL_SEC,
        "recovery_url": f"{base_url.rstrip('/')}/recover/{token}",
    }
    _recovery_sessions[token] = session
    return {
        "token": token,
        "order_id": order_id,
        "amount_inr": amount_inr,
        "preferred_gateways": preferred,
        "expires_in_seconds": RECOVERY_TTL_SEC,
        "recovery_url": session["recovery_url"],
        "whatsapp_message": (
            f"Hi! Your payment of INR {amount_inr:.2f} for order {order_id} "
            f"hit a temporary bank glitch. Complete it in 1 click here: {session['recovery_url']}"
        ),
    }


def get_recovery_session(token: str) -> Optional[Dict[str, Any]]:
    sess = _recovery_sessions.get(token)
    if not sess:
        return None
    if time.time() > sess["expires_at"]:
        sess["status"] = "EXPIRED"
        return None
    return sess


async def recover_live_payment(
    store: StateStore,
    order_id: str,
    failed_gateway: str,
    amount_inr: float,
    bin_prefix: str = "411111",
    mcc: str = "5411",
    error_code: str = "",
    error_reason: str = "",
    error_source: str = "",
    error_description: str = "",
    attempt_number: int = 1,
    base_url: str = "http://127.0.0.1:8000",
) -> Dict[str, Any]:
    failed_gw = (failed_gateway or "").strip().lower()
    decline_type, decline_note = classify_checkout_decline(
        error_code=error_code,
        error_reason=error_reason,
        error_source=error_source,
        error_description=error_description,
    )

    if decline_type == "HARD":
        return {
            "status": "HARD_DECLINED_NO_RETRY",
            "recoverable": False,
            "decline_type": "HARD",
            "parent_order_id": order_id,
            "failed_gateway": failed_gw,
            "reason": decline_note,
        }

    if attempt_number > 1:
        link = create_recovery_link_session(
            order_id=order_id,
            amount_inr=amount_inr,
            bin_prefix=bin_prefix,
            mcc=mcc,
            failed_gateways=[failed_gw],
            base_url=base_url,
        )
        return {
            "status": "MAX_RECOVERY_REACHED",
            "recoverable": False,
            "decline_type": "SOFT",
            "parent_order_id": order_id,
            "failed_gateway": failed_gw,
            "reason": "Max in-checkout silent retries reached; generated 1-click recovery link.",
            **link,
        }

    # Failed gateway + BIN ka health score immediately downgrade karo
    if failed_gw in SUPPORTED_LIVE_GATEWAYS:
        await store.record_gateway_failure(failed_gw, bin_prefix)
        asyncio.create_task(sync_gateway_health_to_rust(failed_gw, True, 0.95))

    alternate_gateways = [g for g in SUPPORTED_LIVE_GATEWAYS if g != failed_gw]
    if not alternate_gateways:
        return {
            "status": "NO_ALTERNATE_GATEWAY",
            "recoverable": False,
            "decline_type": "SOFT",
            "parent_order_id": order_id,
            "failed_gateway": failed_gw,
        }

    recovery_order_id = f"{order_id}_r{attempt_number}"
    recovery_idem_key = f"rec_{order_id}_{failed_gw}_a{attempt_number}"

    result = await execute_live_payment(
        store=store,
        order_id=recovery_order_id,
        idempotency_key=recovery_idem_key,
        amount_inr=amount_inr,
        bin_prefix=bin_prefix,
        mcc=mcc,
        preferred_gateways=alternate_gateways,
    )

    link = create_recovery_link_session(
        order_id=order_id,
        amount_inr=amount_inr,
        bin_prefix=bin_prefix,
        mcc=mcc,
        failed_gateways=[failed_gw],
        base_url=base_url,
    )

    if result.get("status") != "PROCESSING":
        return {
            "status": "RECOVERY_FAILED",
            "recoverable": False,
            "decline_type": "SOFT",
            "parent_order_id": order_id,
            "failed_gateway": failed_gw,
            "gateway_response": result,
            "recovery_url": link["recovery_url"],
            "whatsapp_message": link["whatsapp_message"],
        }

    return {
        "status": "RECOVERING",
        "recoverable": True,
        "decline_type": "SOFT",
        "decline_note": decline_note,
        "parent_order_id": order_id,
        "order_id": result["order_id"],
        "failed_gateway": failed_gw,
        "gateway": result["gateway"],
        "gateway_order_id": result["gateway_order_id"],
        "payment_session_id": result.get("payment_session_id"),
        "failover_triggered": True,
        "attempt_number": attempt_number,
        "recovery_token": link["token"],
        "recovery_url": link["recovery_url"],
        "whatsapp_message": link["whatsapp_message"],
    }
