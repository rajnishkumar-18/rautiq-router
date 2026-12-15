# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
"""
Rautiq Option 4: Automated Settlement Reconciliation & MDR Fee-Leak Detector.
Cross-checks gateway payout CSVs and live PostgreSQL transactions against contracted
MDR + 18% GST schedules, double-capture alerts, and soft-decline revenue leaks.
"""
from __future__ import annotations

import csv
import io
import uuid
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

try:
    from .leak_audit import HARD_DECLINE_KEYWORDS, SOFT_DECLINE_KEYWORDS, _pick_field
except ImportError:
    from backend.app.leak_audit import HARD_DECLINE_KEYWORDS, SOFT_DECLINE_KEYWORDS, _pick_field


# Contracted base MDR schedule (aligned with Rust hot-path router)
CONTRACTED_BASE_MDR: Dict[str, float] = {
    "hdfc_direct": 0.0120,
    "cashfree": 0.0175,
    "payu": 0.0185,
    "razorpay": 0.0200,
}

METHOD_MDR_MULTIPLIER: Dict[str, float] = {
    "UPI": 0.10,
    "RUPAY": 0.45,
    "NETBANKING": 0.90,
    "NB": 0.90,
    "CARD": 1.00,
    "CREDIT_CARD": 1.00,
    "DEBIT_CARD": 1.00,
}

GST_RATE = 0.18
DISCREPANCY_TOLERANCE_INR = 0.50


def get_contracted_mdr(gateway: str, payment_method: str = "CARD") -> float:
    base = CONTRACTED_BASE_MDR.get((gateway or "").strip().lower(), 0.0200)
    mult = METHOD_MDR_MULTIPLIER.get((payment_method or "CARD").strip().upper(), 0.85)
    return round(base * mult, 6)


def _to_float(raw: Any, default: float = 0.0) -> float:
    if raw is None:
        return default
    if isinstance(raw, (int, float)):
        return float(raw)
    cleaned = str(raw).replace(",", "").replace("INR", "").replace("Rs.", "").replace("₹", "").strip()
    try:
        return float(cleaned)
    except ValueError:
        return default


def _classify_error_soft(reason: str) -> bool:
    r = (reason or "").lower()
    if not r:
        return False
    if any(k in r for k in HARD_DECLINE_KEYWORDS):
        return False
    return any(k in r for k in SOFT_DECLINE_KEYWORDS) or r == "unknown_gateway_error"


async def run_live_settlement_audit(
    state_store: Any,
    stale_minutes: int = 30,
    persist: bool = True,
) -> Dict[str, Any]:
    """Audits live Postgres transactions, duplicate-capture alerts, and cost-routing headroom."""
    dataset = await state_store.get_live_audit_dataset(stale_minutes=stale_minutes)
    txs: List[Dict[str, Any]] = dataset.get("transactions", [])
    alerts: List[Dict[str, Any]] = dataset.get("duplicate_alerts", [])

    total_tx = len(txs)
    captured_txs = [t for t in txs if str(t.get("status", "")).upper() == "SUCCESS"]
    failed_txs = [t for t in txs if str(t.get("status", "")).upper() == "FAILED"]
    stuck_txs = dataset.get("stuck_processing", [])

    captured_gmv = round(sum(_to_float(t.get("amount_inr")) for t in captured_txs), 2)
    stuck_gmv = round(sum(_to_float(t.get("amount_inr")) for t in stuck_txs), 2)

    soft_failed_gmv = 0.0
    soft_failed_count = 0
    reason_counts: Counter[str] = Counter()
    for t in failed_txs:
        reason = str(t.get("error_reason") or "unknown_gateway_error")
        reason_counts[reason.lower()] += 1
        if _classify_error_soft(reason):
            soft_failed_count += 1
            soft_failed_gmv += _to_float(t.get("amount_inr"))

    # Estimate MDR paid vs cheapest live rail (cashfree 1.75%) across captured transactions
    estimated_mdr_paid = 0.0
    optimal_mdr_cost = 0.0
    cheapest_live_base = CONTRACTED_BASE_MDR["cashfree"]
    for t in captured_txs:
        amt = _to_float(t.get("amount_inr"))
        gw = str(t.get("selected_gateway") or "razorpay").lower()
        method = "CARD" if t.get("bin_prefix") else "UPI"
        actual_rate = get_contracted_mdr(gw, method)
        opt_rate = round(cheapest_live_base * METHOD_MDR_MULTIPLIER.get(method, 1.0), 6)
        estimated_mdr_paid += amt * actual_rate
        optimal_mdr_cost += amt * min(actual_rate, opt_rate)

    mdr_optimization_headroom = round(max(0.0, estimated_mdr_paid - optimal_mdr_cost), 2)

    pending_double_capture_alerts = [
        a for a in alerts if str(a.get("refund_status") or "").upper() != "REFUNDED"
    ]
    double_capture_exposure = round(
        sum(_to_float(a.get("amount_inr")) for a in pending_double_capture_alerts), 2
    )

    recoverable_soft_leak = round(soft_failed_gmv * 0.75, 2)
    total_detected_exposure = round(
        recoverable_soft_leak + stuck_gmv + double_capture_exposure + mdr_optimization_headroom,
        2,
    )

    audit_id = f"aud_live_{uuid.uuid4().hex[:12]}"
    report = {
        "audit_id": audit_id,
        "audit_type": "LIVE_LEDGER_AUDIT",
        "storage": dataset.get("storage", "unknown"),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "summary": {
            "total_transactions": total_tx,
            "captured_count": len(captured_txs),
            "failed_count": len(failed_txs),
            "soft_declines_recoverable": soft_failed_count,
            "stuck_processing_count": len(stuck_txs),
            "pending_double_capture_refunds": len(pending_double_capture_alerts),
        },
        "financial_exposure_inr": {
            "captured_gmv_inr": captured_gmv,
            "estimated_contracted_mdr_inr": round(estimated_mdr_paid, 2),
            "mdr_routing_headroom_inr": mdr_optimization_headroom,
            "recoverable_soft_decline_inr": recoverable_soft_leak,
            "stuck_processing_gmv_inr": stuck_gmv,
            "pending_double_capture_exposure_inr": double_capture_exposure,
            "total_actionable_leakage_inr": total_detected_exposure,
        },
        "top_failure_reasons": [
            {"reason": r, "count": c} for r, c in reason_counts.most_common(5)
        ],
    }

    if persist:
        await state_store.save_settlement_audit_run(
            audit_id=audit_id,
            audit_type="LIVE_LEDGER_AUDIT",
            total_rows=total_tx,
            total_leakage_inr=total_detected_exposure,
            summary=report,
        )
    return report


async def reconcile_settlement_csv(
    csv_bytes: bytes,
    state_store: Any,
    gateway_filter: Optional[str] = None,
    persist: bool = True,
) -> Dict[str, Any]:
    """
    Reconciles an uploaded gateway payout CSV against contracted MDR + 18% GST
    and live PostgreSQL payment_transactions to surface overcharges, short payouts,
    missing payouts, and orphan settlements.
    """
    text = csv_bytes.decode("utf-8-sig", errors="replace")
    reader = csv.DictReader(io.StringIO(text))

    dataset = await state_store.get_live_audit_dataset(stale_minutes=30)
    db_txs: List[Dict[str, Any]] = dataset.get("transactions", [])
    db_by_id: Dict[str, Dict[str, Any]] = {str(t["id"]): t for t in db_txs}
    db_by_gw_order: Dict[str, Dict[str, Any]] = {
        str(t["gateway_order_id"]): t for t in db_txs if t.get("gateway_order_id")
    }

    rows_scanned = 0
    total_gross_inr = 0.0
    total_settled_inr = 0.0
    total_mdr_overcharge_inr = 0.0
    total_short_settlement_inr = 0.0

    mdr_overcharges: List[Dict[str, Any]] = []
    short_settlements: List[Dict[str, Any]] = []
    orphan_settlements: List[Dict[str, Any]] = []
    settled_tx_ids = set()
    seen_gateways = set()

    for row in reader:
        rows_scanned += 1
        order_id = _pick_field(
            row, ("order_id", "merchant_order_id", "tx_id", "transaction_id", "receipt")
        )
        gw_order_id = _pick_field(row, ("gateway_order_id", "pg_order_id", "rzp_order_id"))
        gateway = (
            _pick_field(row, ("gateway", "provider", "pg", "connector"), gateway_filter or "razorpay")
            .lower()
        )
        method = _pick_field(row, ("payment_method", "method", "rail"), "CARD").upper()
        utr = _pick_field(row, ("utr", "settlement_id", "payout_id", "reference_id"), "PENDING_UTR")

        gross = _to_float(_pick_field(row, ("gross_amount", "amount", "amount_inr", "order_amount"), "0"))
        fee_charged = _to_float(_pick_field(row, ("fee_charged", "mdr_fee", "fee", "gateway_fee"), "0"))
        tax_raw = _pick_field(row, ("tax", "gst", "fee_tax"), "")
        tax_charged = _to_float(tax_raw, round(fee_charged * GST_RATE, 2))
        settled_raw = _pick_field(row, ("settled_amount", "net_amount", "payout_amount", "net_settled"), "")
        settled = _to_float(settled_raw, round(gross - fee_charged - tax_charged, 2))

        total_gross_inr += gross
        total_settled_inr += settled
        seen_gateways.add(gateway)

        # 1) Match against Postgres ledger
        matched_tx = db_by_id.get(order_id) or (db_by_gw_order.get(gw_order_id) if gw_order_id else None)
        if matched_tx:
            settled_tx_ids.add(str(matched_tx["id"]))
        else:
            orphan_settlements.append(
                {
                    "order_id": order_id or gw_order_id or f"row_{rows_scanned}",
                    "gateway": gateway,
                    "gross_amount_inr": round(gross, 2),
                    "utr": utr,
                    "issue": "ORPHAN_SETTLEMENT_NOT_IN_LEDGER",
                }
            )

        # 2) Contracted MDR Overcharge Check
        contracted_rate = get_contracted_mdr(gateway, method)
        expected_fee = round(gross * contracted_rate, 2)
        overcharge = round(fee_charged - expected_fee, 2)
        if overcharge > DISCREPANCY_TOLERANCE_INR:
            total_mdr_overcharge_inr += overcharge
            mdr_overcharges.append(
                {
                    "order_id": order_id or gw_order_id,
                    "gateway": gateway,
                    "payment_method": method,
                    "gross_amount_inr": round(gross, 2),
                    "contracted_mdr_pct": round(contracted_rate * 100, 3),
                    "expected_fee_inr": expected_fee,
                    "charged_fee_inr": round(fee_charged, 2),
                    "overcharge_inr": overcharge,
                }
            )

        # 3) Net Payout Short-Settlement Check
        expected_net = round(gross - fee_charged - tax_charged, 2)
        shortfall = round(expected_net - settled, 2)
        if shortfall > DISCREPANCY_TOLERANCE_INR:
            total_short_settlement_inr += shortfall
            short_settlements.append(
                {
                    "order_id": order_id or gw_order_id,
                    "gateway": gateway,
                    "gross_amount_inr": round(gross, 2),
                    "expected_net_inr": expected_net,
                    "actual_settled_inr": round(settled, 2),
                    "shortfall_inr": shortfall,
                    "utr": utr,
                }
            )

    # 4) Missing Payout Check: Captured SUCCESS orders in DB with no matching CSV settlement row
    target_gateways = {gateway_filter.lower()} if gateway_filter else seen_gateways
    missing_payouts: List[Dict[str, Any]] = []
    missing_payout_gmv = 0.0
    for t in db_txs:
        if str(t.get("status") or "").upper() != "SUCCESS":
            continue
        gw = str(t.get("selected_gateway") or "").lower()
        if target_gateways and gw not in target_gateways:
            continue
        if str(t["id"]) not in settled_tx_ids:
            amt = _to_float(t.get("amount_inr"))
            missing_payout_gmv += amt
            missing_payouts.append(
                {
                    "order_id": str(t["id"]),
                    "gateway": gw,
                    "amount_inr": round(amt, 2),
                    "gateway_payment_id": t.get("gateway_payment_id"),
                    "issue": "CAPTURED_BUT_MISSING_FROM_SETTLEMENT_CSV",
                }
            )

    total_leakage = round(
        total_mdr_overcharge_inr + total_short_settlement_inr + missing_payout_gmv, 2
    )
    audit_id = f"aud_csv_{uuid.uuid4().hex[:12]}"

    report = {
        "audit_id": audit_id,
        "audit_type": "SETTLEMENT_CSV_RECONCILIATION",
        "storage": dataset.get("storage", "unknown"),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "summary": {
            "rows_scanned": rows_scanned,
            "matched_ledger_orders": len(settled_tx_ids),
            "mdr_overcharge_count": len(mdr_overcharges),
            "short_settlement_count": len(short_settlements),
            "orphan_settlement_count": len(orphan_settlements),
            "missing_payout_count": len(missing_payouts),
        },
        "leakage_breakdown_inr": {
            "total_gross_reconciled_inr": round(total_gross_inr, 2),
            "total_net_settled_inr": round(total_settled_inr, 2),
            "mdr_overcharge_inr": round(total_mdr_overcharge_inr, 2),
            "short_settlement_inr": round(total_short_settlement_inr, 2),
            "missing_payout_gmv_inr": round(missing_payout_gmv, 2),
            "total_detected_leakage_inr": total_leakage,
        },
        "findings": {
            "mdr_overcharges": mdr_overcharges[:25],
            "short_settlements": short_settlements[:25],
            "orphan_settlements": orphan_settlements[:25],
            "missing_payouts": missing_payouts[:25],
        },
        "recommendation": (
            f"Raise PG dispute for INR {total_mdr_overcharge_inr + total_short_settlement_inr:,.2f} "
            f"in fee/payout discrepancies and trace {len(missing_payouts)} unsettled captured orders."
            if total_leakage > 0
            else "Settlement file cleanly matches contracted MDR and ledger records."
        ),
    }

    if persist:
        await state_store.save_settlement_audit_run(
            audit_id=audit_id,
            audit_type="SETTLEMENT_CSV_RECONCILIATION",
            total_rows=rows_scanned,
            total_leakage_inr=total_leakage,
            summary=report,
        )
    return report
