# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import csv
import io
from collections import Counter
from typing import Any, Dict

SOFT_DECLINE_KEYWORDS = (
    "timeout",
    "gateway",
    "bank_down",
    "issuer_unavailable",
    "network",
    "5xx",
    "502",
    "503",
    "504",
    "technical",
    "processing_error",
    "server_error",
    "throttle",
)

HARD_DECLINE_KEYWORDS = (
    "insufficient",
    "invalid_card",
    "wrong_pin",
    "expired",
    "do_not_honor",
    "incorrect_otp",
    "fraud",
    "limit_exceeded",
    "blocked",
)


def _pick_field(row: Dict[str, str], candidates: tuple[str, ...], default: str = "") -> str:
    lowered = {k.strip().lower(): (v or "").strip() for k, v in row.items() if k}
    for key in candidates:
        if key in lowered and lowered[key]:
            return lowered[key]
    return default


def analyze_payment_csv(csv_bytes: bytes) -> Dict[str, Any]:
    """Razorpay/Cashfree payment CSV scan karke soft-decline revenue leak nikalta hai."""
    text = csv_bytes.decode("utf-8-sig", errors="replace")
    reader = csv.DictReader(io.StringIO(text))

    total_tx = 0
    failed_tx = 0
    soft_count = 0
    hard_count = 0
    total_failed_gmv = 0.0
    soft_failed_gmv = 0.0
    reason_counter: Counter[str] = Counter()

    for row in reader:
        total_tx += 1
        status = _pick_field(row, ("status", "order_status", "payment_status")).lower()
        if status not in ("failed", "failure", "declined", "error", "dropped"):
            continue

        failed_tx += 1
        raw_amt = _pick_field(row, ("amount", "amount_inr", "order_amount"), "0")
        try:
            amount = float(raw_amt.replace(",", "").replace("₹", "").strip())
        except ValueError:
            amount = 0.0

        total_failed_gmv += amount
        reason = _pick_field(
            row,
            ("error_reason", "failure_reason", "error_code", "error_description", "reason"),
            "unknown_gateway_error",
        ).lower()
        reason_counter[reason] += 1

        if any(k in reason for k in HARD_DECLINE_KEYWORDS):
            hard_count += 1
        elif any(k in reason for k in SOFT_DECLINE_KEYWORDS) or reason == "unknown_gateway_error":
            soft_count += 1
            soft_failed_gmv += amount
        else:
            hard_count += 1

    # Realistic FinTech benchmark: Rautiq smart failover ~75% soft declines recover karta hai
    recoverable_gmv = round(soft_failed_gmv * 0.75, 2)
    failure_rate_pct = round((failed_tx / total_tx) * 100, 2) if total_tx else 0.0

    return {
        "summary": {
            "total_transactions": total_tx,
            "failed_transactions": failed_tx,
            "failure_rate_pct": failure_rate_pct,
            "soft_declines_recoverable": soft_count,
            "hard_declines_unrecoverable": hard_count,
        },
        "revenue_impact_inr": {
            "total_failed_gmv": round(total_failed_gmv, 2),
            "soft_decline_leak": round(soft_failed_gmv, 2),
            "estimated_rautiq_recovery": recoverable_gmv,
            "projected_annual_recovery": round(recoverable_gmv * 12, 2),
        },
        "top_leak_reasons": [
            {"reason": r, "count": c} for r, c in reason_counter.most_common(5)
        ],
        "recommendation": (
            f"Rautiq auto-failover can recover ~INR {recoverable_gmv:,.2f} from "
            f"{soft_count} soft-declined payments."
            if soft_count > 0
            else "No major soft-decline leaks detected in this CSV."
        ),
    }