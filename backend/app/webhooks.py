# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
"""
Rautiq Signed Webhooks, Live Reconciliation & Cross-Attempt Double-Capture Guard.
Supports Razorpay (HMAC-SHA256 hex) and Cashfree (HMAC-SHA256 base64 + timestamp replay guard).
"""
from __future__ import annotations

import base64
import enum
import hashlib
import hmac
import inspect
import os
import re
import time
from typing import Any, Dict, Optional, Tuple, get_args, get_origin

import httpx

try:
    from .rust_client import sync_gateway_health_to_rust
except ImportError:
    from backend.app.rust_client import sync_gateway_health_to_rust


WEBHOOK_MAX_SKEW_SEC = int(os.getenv("RAUTIQ_WEBHOOK_MAX_SKEW_SEC", "300"))
AUTO_REFUND_LIVE = os.getenv("RAUTIQ_AUTO_REFUND_LIVE", "false").lower() == "true"


def extract_base_order_id(order_id: str) -> str:
    """ord_123_r1 -> ord_123 (links failover attempts to their parent checkout order)."""
    return re.sub(r"_r\d+$", "", (order_id or "").strip())


def get_razorpay_webhook_secret() -> str:
    return (
        os.getenv("RAZORPAY_WEBHOOK_SECRET")
        or os.getenv("RAZORPAY_KEY_SECRET")
        or ""
    ).strip()


def get_cashfree_webhook_secret() -> str:
    return (
        os.getenv("CASHFREE_WEBHOOK_SECRET")
        or os.getenv("CASHFREE_SECRET_KEY")
        or ""
    ).strip()


def verify_razorpay_signature(
    raw_body: bytes, signature: Optional[str], secret: str
) -> Tuple[bool, str]:
    if not secret:
        return False, "Razorpay webhook secret not configured"
    if not signature:
        return False, "Missing X-Razorpay-Signature header"
    expected = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, signature.strip()):
        return False, "Invalid Razorpay HMAC-SHA256 signature"
    return True, "ok"


def verify_cashfree_signature(
    raw_body: bytes,
    timestamp: Optional[str],
    signature: Optional[str],
    secret: str,
    max_skew_sec: int = WEBHOOK_MAX_SKEW_SEC,
) -> Tuple[bool, str]:
    if not secret:
        return False, "Cashfree webhook secret not configured"
    if not timestamp or not signature:
        return False, "Missing x-webhook-timestamp or x-webhook-signature header"

    # Replay window protection (accepts Unix seconds or milliseconds)
    try:
        ts_raw = float(timestamp.strip())
        ts_sec = ts_raw / 1000.0 if ts_raw > 1e12 else ts_raw
    except ValueError:
        return False, "Malformed x-webhook-timestamp header"

    if abs(time.time() - ts_sec) > max_skew_sec:
        return False, f"Webhook timestamp outside +/-{max_skew_sec}s replay window"

    signed_payload = timestamp.strip().encode("utf-8") + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).digest()
    expected = base64.b64encode(digest).decode("utf-8")
    if not hmac.compare_digest(expected, signature.strip()):
        return False, "Invalid Cashfree HMAC-SHA256 signature"
    return True, "ok"


def normalize_razorpay_event(
    payload: Dict[str, Any],
    raw_body: bytes,
    event_id_header: Optional[str] = None,
) -> Dict[str, Any]:
    event_type = str(payload.get("event") or "unknown").lower()
    p_data = payload.get("payload") or {}
    payment_ent = (p_data.get("payment") or {}).get("entity") or {}
    order_ent = (p_data.get("order") or {}).get("entity") or {}
    refund_ent = (p_data.get("refund") or {}).get("entity") or {}

    notes = payment_ent.get("notes") or order_ent.get("notes") or {}
    if not isinstance(notes, dict):
        notes = {}

    gateway_order_id = payment_ent.get("order_id") or order_ent.get("id")
    gateway_payment_id = payment_ent.get("id") or refund_ent.get("payment_id")
    merchant_order_id = (
        notes.get("order_id")
        or notes.get("rautiq_order_id")
        or order_ent.get("receipt")
        or gateway_order_id
        or f"rzp_{gateway_payment_id or 'unknown'}"
    )

    amount_paise = (
        payment_ent.get("amount")
        or order_ent.get("amount")
        or refund_ent.get("amount")
        or 0
    )
    amount_inr = round(float(amount_paise) / 100.0, 2) if amount_paise else 0.0

    method = str(payment_ent.get("method") or "upi").lower()
    card_obj = payment_ent.get("card") if isinstance(payment_ent.get("card"), dict) else {}
    issuer_bank = str(
        payment_ent.get("bank")
        or card_obj.get("issuer")
        or payment_ent.get("wallet")
        or "UNKNOWN"
    )
    error_code = (
        payment_ent.get("error_code")
        or payment_ent.get("error_reason")
        or payment_ent.get("error_description")
    )

    if event_type in ("payment.captured", "order.paid"):
        canonical_status = "SUCCESS"
    elif event_type in ("payment.failed",):
        canonical_status = "FAILED"
    elif event_type in ("refund.processed", "payment.refunded"):
        canonical_status = "REFUNDED"
    else:
        canonical_status = "IGNORED"

    payload_hash = hashlib.sha256(raw_body).hexdigest()
    event_id = (
        (event_id_header or "").strip()
        or f"rzp:{event_type}:{gateway_payment_id or payload_hash[:16]}"
    )

    return {
        "gateway": "razorpay",
        "event_id": event_id,
        "event_type": event_type,
        "canonical_status": canonical_status,
        "order_id": str(merchant_order_id),
        "base_order_id": extract_base_order_id(str(merchant_order_id)),
        "gateway_order_id": str(gateway_order_id) if gateway_order_id else None,
        "gateway_payment_id": str(gateway_payment_id) if gateway_payment_id else None,
        "amount_inr": amount_inr,
        "payment_method": method,
        "issuer_bank": issuer_bank,
        "error_code": str(error_code) if error_code else None,
        "payload_hash": payload_hash,
    }


def normalize_cashfree_event(
    payload: Dict[str, Any],
    raw_body: bytes,
    timestamp: str,
    idem_header: Optional[str] = None,
) -> Dict[str, Any]:
    event_type = str(payload.get("type") or "UNKNOWN").upper()
    data = payload.get("data") or {}
    order_obj = data.get("order") or {}
    payment_obj = data.get("payment") or {}
    refund_obj = data.get("refund") or {}

    merchant_order_id = (
        order_obj.get("order_id")
        or refund_obj.get("order_id")
        or f"cf_{payment_obj.get('cf_payment_id', 'unknown')}"
    )
    gateway_order_id = str(merchant_order_id)
    gateway_payment_id = payment_obj.get("cf_payment_id") or refund_obj.get("cf_payment_id")

    raw_amount = (
        payment_obj.get("payment_amount")
        or order_obj.get("order_amount")
        or refund_obj.get("refund_amount")
        or 0
    )
    amount_inr = round(float(raw_amount), 2) if raw_amount else 0.0

    pm_raw = payment_obj.get("payment_method")
    if isinstance(pm_raw, dict) and pm_raw:
        method = str(next(iter(pm_raw.keys()))).lower()
        nested = pm_raw.get(next(iter(pm_raw.keys())))
        issuer_bank = (
            str(nested.get("card_bank_name") or nested.get("netbanking_bank_name") or "UNKNOWN")
            if isinstance(nested, dict)
            else "UNKNOWN"
        )
    else:
        method = str(payment_obj.get("payment_group") or "upi").lower()
        issuer_bank = str(payment_obj.get("bank_reference") or "UNKNOWN")

    err_det = data.get("error_details") if isinstance(data.get("error_details"), dict) else {}
    error_code = (
        err_det.get("error_code")
        or err_det.get("error_reason")
        or payment_obj.get("payment_message")
    )

    if event_type == "PAYMENT_SUCCESS_WEBHOOK" or str(payment_obj.get("payment_status") or "").upper() == "SUCCESS":
        canonical_status = "SUCCESS"
    elif event_type in ("PAYMENT_FAILED_WEBHOOK", "PAYMENT_USER_DROPPED_WEBHOOK"):
        canonical_status = "FAILED"
    elif event_type == "REFUND_STATUS_WEBHOOK" and str(refund_obj.get("refund_status") or "").upper() == "SUCCESS":
        canonical_status = "REFUNDED"
    else:
        canonical_status = "IGNORED"

    payload_hash = hashlib.sha256(timestamp.encode("utf-8") + raw_body).hexdigest()
    event_id = (
        (idem_header or "").strip()
        or f"cf:{event_type}:{gateway_payment_id or payload_hash[:16]}"
    )

    return {
        "gateway": "cashfree",
        "event_id": event_id,
        "event_type": event_type,
        "canonical_status": canonical_status,
        "order_id": str(merchant_order_id),
        "base_order_id": extract_base_order_id(str(merchant_order_id)),
        "gateway_order_id": gateway_order_id,
        "gateway_payment_id": str(gateway_payment_id) if gateway_payment_id else None,
        "amount_inr": amount_inr,
        "payment_method": method,
        "issuer_bank": issuer_bank,
        "error_code": str(error_code) if error_code else None,
        "payload_hash": payload_hash,
    }


def _coerce_value_for_field(val: Any, annotation: Any) -> Any:
    origin = get_origin(annotation)
    args = get_args(annotation)

    # Handle Optional / Union
    if origin is not None and type(None) in args:
        non_none = [a for a in args if a is not type(None)]
        if non_none:
            return _coerce_value_for_field(val, non_none[0])

    # Handle Literal[...]
    if str(origin).endswith("Literal") and args:
        if val in args:
            return val
        s = str(val).lower()
        for a in args:
            if str(a).lower() == s:
                return a
        return args[0]

    # Handle Enum
    if inspect.isclass(annotation) and issubclass(annotation, enum.Enum):
        s = str(val).lower()
        for member in annotation:
            if str(member.value).lower() == s or member.name.lower() == s:
                return member
        return next(iter(annotation))

    return val


def _build_payment_context_safe(
    ctx_cls: Any,
    amount_inr: float,
    payment_method: str,
    issuer_bank: str,
    bin_prefix: Optional[str] = None,
    mcc: str = "5411",
) -> Any:
    known = {
        "amount": amount_inr if amount_inr > 0 else 100.0,
        "amount_inr": amount_inr if amount_inr > 0 else 100.0,
        "currency": "INR",
        "payment_method": payment_method or "upi",
        "issuer_bank": issuer_bank or "UNKNOWN",
        "bin_prefix": (bin_prefix or "411111")[:6],
        "mcc": mcc or "5411",
        "card_network": "VISA",
        "merchant_id": "rautiq_webhook",
        "customer_tier": "standard",
        "retry_count": 0,
        "is_international": False,
    }

    fields = getattr(ctx_cls, "model_fields", None) or getattr(ctx_cls, "__fields__", {})
    kwargs: Dict[str, Any] = {}
    for name, field_info in fields.items():
        ann = getattr(field_info, "annotation", None) or getattr(field_info, "outer_type_", Any)
        if name in known:
            kwargs[name] = _coerce_value_for_field(known[name], ann)
        else:
            is_req = field_info.is_required() if hasattr(field_info, "is_required") else getattr(field_info, "required", False)
            if is_req:
                kwargs[name] = _coerce_value_for_field("unknown", ann)
    return ctx_cls(**kwargs)


async def initiate_auto_refund(
    gateway: str,
    gateway_payment_id: Optional[str],
    amount_inr: float,
    order_id: str,
    alert_id: str,
) -> Dict[str, str]:
    """
    Triggers live/sandbox refund API if RAUTIQ_AUTO_REFUND_LIVE=true,
    otherwise records a safe deterministic refund queue ticket.
    """
    if not AUTO_REFUND_LIVE or not gateway_payment_id:
        return {
            "refund_status": "QUEUED_FOR_AUTO_REFUND",
            "refund_reference": f"rfnd_auto_{alert_id[:12]}",
            "mode": "dry_run_guard",
        }

    try:
        async with httpx.AsyncClient(timeout=6.0) as client:
            if gateway == "razorpay":
                res = await client.post(
                    f"https://api.razorpay.com/v1/payments/{gateway_payment_id}/refund",
                    auth=(
                        os.getenv("RAZORPAY_KEY_ID", ""),
                        os.getenv("RAZORPAY_KEY_SECRET", ""),
                    ),
                    json={
                        "amount": int(round(amount_inr * 100)),
                        "notes": {"reason": "rautiq_double_capture_guard", "alert_id": alert_id},
                    },
                )
                if res.status_code < 300:
                    data = res.json()
                    return {
                        "refund_status": "AUTO_REFUND_INITIATED",
                        "refund_reference": str(data.get("id") or f"rzp_rfnd_{alert_id[:10]}"),
                        "mode": "live_api",
                    }
            elif gateway == "cashfree":
                res = await client.post(
                    f"https://sandbox.cashfree.com/pg/orders/{order_id}/refunds",
                    headers={
                        "x-client-id": os.getenv("CASHFREE_APP_ID", ""),
                        "x-client-secret": os.getenv("CASHFREE_SECRET_KEY", ""),
                        "x-api-version": "2023-08-01",
                    },
                    json={
                        "refund_amount": round(amount_inr, 2),
                        "refund_id": f"rfnd_{alert_id[:16]}",
                        "refund_note": "Rautiq Cross-Attempt Double-Capture Guard",
                    },
                )
                if res.status_code < 300:
                    data = res.json()
                    return {
                        "refund_status": "AUTO_REFUND_INITIATED",
                        "refund_reference": str(data.get("cf_refund_id") or f"cf_rfnd_{alert_id[:10]}"),
                        "mode": "live_api",
                    }
    except Exception as exc:
        return {
            "refund_status": "AUTO_REFUND_RETRY_PENDING",
            "refund_reference": f"err:{type(exc).__name__}",
            "mode": "live_api_error",
        }

    return {
        "refund_status": "AUTO_REFUND_RETRY_PENDING",
        "refund_reference": f"rfnd_retry_{alert_id[:10]}",
        "mode": "live_api_non2xx",
    }


async def process_verified_webhook(
    normalized: Dict[str, Any],
    state_store: Any,
    router_engine: Any,
    predictive_radar: Any,
    circuit_breaker: Any,
    payment_context_cls: Any,
    background_tasks: Any = None,
) -> Dict[str, Any]:
    # 1) Atomic Event Deduplication (Redis + Postgres + RAM fallback)
    is_new = await state_store.record_webhook_event_once(
        event_id=normalized["event_id"],
        gateway=normalized["gateway"],
        event_type=normalized["event_type"],
        order_id=normalized["order_id"],
        base_order_id=normalized["base_order_id"],
        gateway_payment_id=normalized["gateway_payment_id"],
        payload_hash=normalized["payload_hash"],
    )
    if not is_new:
        return {
            "status": "duplicate_ignored",
            "idempotent": True,
            "gateway": normalized["gateway"],
            "event_id": normalized["event_id"],
            "order_id": normalized["order_id"],
        }

    canonical_status = normalized["canonical_status"]
    if canonical_status == "IGNORED":
        return {
            "status": "ignored_event_type",
            "event_type": normalized["event_type"],
            "event_id": normalized["event_id"],
        }

    # 2) Atomic Reconciliation + Cross-Attempt Double-Capture Guard
    recon = await state_store.reconcile_webhook_payment(
        order_id=normalized["order_id"],
        base_order_id=normalized["base_order_id"],
        gateway=normalized["gateway"],
        canonical_status=canonical_status,
        amount_inr=normalized["amount_inr"],
        gateway_order_id=normalized["gateway_order_id"],
        gateway_payment_id=normalized["gateway_payment_id"],
        error_reason=normalized["error_code"],
    )

    # 3) Double-Capture Auto-Refund Guard
    if recon["action"] == "DUPLICATE_CAPTURE_REFUND_REQUIRED":
        alert = recon["duplicate_alert"]
        refund_res = await initiate_auto_refund(
            gateway=normalized["gateway"],
            gateway_payment_id=normalized["gateway_payment_id"],
            amount_inr=recon.get("amount_inr") or normalized["amount_inr"],
            order_id=recon["tx_id"],
            alert_id=alert["alert_id"],
        )
        await state_store.update_duplicate_alert_refund_status(
            alert_id=alert["alert_id"],
            refund_status=refund_res["refund_status"],
            refund_reference=refund_res["refund_reference"],
        )
        return {
            "status": "duplicate_capture_guarded",
            "action": "DUPLICATE_CAPTURE_REFUND_REQUIRED",
            "gateway": normalized["gateway"],
            "event_id": normalized["event_id"],
            "base_order_id": recon["base_order_id"],
            "primary_tx_id": alert["primary_tx_id"],
            "primary_gateway": alert["primary_gateway"],
            "duplicate_tx_id": alert["duplicate_tx_id"],
            "duplicate_gateway": alert["duplicate_gateway"],
            "alert_id": alert["alert_id"],
            "refund": refund_res,
            "bandit_rust_synced": False,
        }

    # 4) Closed-Loop Ground-Truth Sync -> Thompson Sampling + Radar + Circuit Breaker + Rust (:8080)
    synced = False
    computed_reward: Optional[float] = None
    rust_circuit_open: Optional[bool] = None

    if canonical_status in ("SUCCESS", "FAILED") and recon.get("state_changed"):
        is_success = canonical_status == "SUCCESS"
        gw = normalized["gateway"]
        latency_ms = 220.0 if is_success else 1850.0
        tx_amount = recon.get("amount_inr") or normalized["amount_inr"] or 100.0
        bin_prefix = recon.get("bin_prefix")
        mcc = recon.get("mcc") or "5411"

        ctx = _build_payment_context_safe(
            payment_context_cls,
            amount_inr=tx_amount,
            payment_method=normalized["payment_method"],
            issuer_bank=normalized["issuer_bank"],
            bin_prefix=bin_prefix,
            mcc=mcc,
        )

        computed_reward = float(
            router_engine.update_online(ctx, gw, is_success, latency_ms)
        )
        predictive_radar.record_outcome(
            gw,
            ctx.payment_method,
            ctx.issuer_bank,
            latency_ms,
            is_success,
            normalized["error_code"],
        )
        circuit_breaker.record_outcome(
            gw,
            is_success,
            latency_ms,
            normalized["error_code"],
        )

        if is_success:
            rust_circuit_open = False
            pre_failure_risk = 0.05
        else:
            await state_store.record_gateway_failure(gw, bin_prefix)
            tripped = await state_store.is_gateway_tripped(gw, bin_prefix)
            rust_circuit_open = bool(tripped)
            pre_failure_risk = 0.92 if tripped else 0.48

        await sync_gateway_health_to_rust(gw, rust_circuit_open, pre_failure_risk)

        if background_tasks is not None:
            background_tasks.add_task(
                state_store.atomic_update_gateway, gw, computed_reward, is_success, latency_ms
            )
            background_tasks.add_task(
                state_store.log_to_postgres,
                recon["tx_id"],
                gw,
                str(ctx.payment_method),
                str(ctx.issuer_bank),
                float(tx_amount),
                is_success,
                latency_ms,
                normalized["error_code"],
                computed_reward,
            )
        else:
            await state_store.atomic_update_gateway(gw, computed_reward, is_success, latency_ms)
            await state_store.log_to_postgres(
                recon["tx_id"],
                gw,
                str(ctx.payment_method),
                str(ctx.issuer_bank),
                float(tx_amount),
                is_success,
                latency_ms,
                normalized["error_code"],
                computed_reward,
            )
        synced = True

    return {
        "status": "reconciled",
        "action": recon["action"],
        "state_changed": recon.get("state_changed", False),
        "gateway": normalized["gateway"],
        "event_id": normalized["event_id"],
        "order_id": recon["tx_id"],
        "base_order_id": recon["base_order_id"],
        "canonical_status": canonical_status,
        "bandit_rust_synced": synced,
        "computed_reward": round(computed_reward, 4) if computed_reward is not None else None,
        "rust_circuit_open": rust_circuit_open,
    }
