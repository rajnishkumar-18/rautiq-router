# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
"""
End-to-End Verification for Option 4: Automated Settlement Reconciliation & MDR Fee-Leak Detector.
"""
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

try:
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env")
except Exception:
    pass

from fastapi.testclient import TestClient
from backend.app.main import app, state_store


async def cleanup_seed_rows(order_ids: list[str]) -> None:
    if state_store.pg_pool:
        async with state_store.pg_pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM payment_transactions WHERE id = ANY($1::text[])",
                order_ids,
            )


def main() -> None:
    uid = uuid.uuid4().hex[:8]
    ord_ok = f"ord_aud_ok_{uid}"
    ord_over = f"ord_aud_over_{uid}"
    ord_short = f"ord_aud_short_{uid}"
    ord_missing = f"ord_aud_miss_{uid}"
    ord_softfail = f"ord_aud_fail_{uid}"
    ord_orphan = f"ord_aud_orphan_{uid}"
    seeded_ids = [ord_ok, ord_over, ord_short, ord_missing, ord_softfail]

    with TestClient(app) as client:
        async def seed() -> None:
            await state_store.create_payment_transaction(
                tx_id=ord_ok, idempotency_key=f"ik_{ord_ok}", amount_inr=10000.0,
                selected_gateway="razorpay", bin_prefix="411111", gateway_order_id=f"gw_{ord_ok}", status="SUCCESS",
            )
            await state_store.create_payment_transaction(
                tx_id=ord_over, idempotency_key=f"ik_{ord_over}", amount_inr=20000.0,
                selected_gateway="razorpay", bin_prefix="411111", gateway_order_id=f"gw_{ord_over}", status="SUCCESS",
            )
            await state_store.create_payment_transaction(
                tx_id=ord_short, idempotency_key=f"ik_{ord_short}", amount_inr=10000.0,
                selected_gateway="cashfree", bin_prefix="511111", gateway_order_id=f"gw_{ord_short}", status="SUCCESS",
            )
            await state_store.create_payment_transaction(
                tx_id=ord_missing, idempotency_key=f"ik_{ord_missing}", amount_inr=5000.0,
                selected_gateway="razorpay", bin_prefix="411111", gateway_order_id=f"gw_{ord_missing}", status="SUCCESS",
            )
            await state_store.create_payment_transaction(
                tx_id=ord_softfail, idempotency_key=f"ik_{ord_softfail}", amount_inr=8000.0,
                selected_gateway="razorpay", bin_prefix="411111", gateway_order_id=f"gw_{ord_softfail}", status="FAILED",
            )
            await state_store.update_payment_status_locked(
                ord_softfail, "FAILED", error_reason="issuer_unavailable_503_timeout"
            )

        client.portal.call(seed)

        try:
            # 1) Live Postgres ledger audit
            r1 = client.get("/v1/audit/settlement-live?stale_minutes=30")
            assert r1.status_code == 200, f"Expected 200, got {r1.status_code}: {r1.text}"
            d1 = r1.json()
            assert d1["summary"]["captured_count"] >= 4, d1
            assert d1["summary"]["soft_declines_recoverable"] >= 1, d1
            assert d1["financial_exposure_inr"]["recoverable_soft_decline_inr"] >= 6000.0, d1
            print(
                f"[PASS 1/5] Live settlement audit passed ({d1['storage']}) -> "
                f"captured_gmv=INR {d1['financial_exposure_inr']['captured_gmv_inr']}, "
                f"mdr_headroom=INR {d1['financial_exposure_inr']['mdr_routing_headroom_inr']}, "
                f"recoverable_soft=INR {d1['financial_exposure_inr']['recoverable_soft_decline_inr']}"
            )

            # 2) Settlement CSV reconciliation
            csv_lines = [
                "order_id,gateway,payment_method,gross_amount,fee_charged,tax,settled_amount,utr",
                f"{ord_ok},razorpay,CARD,10000,200,36,9764,UTR_OK_001",
                f"{ord_over},razorpay,CARD,20000,560,100.80,19339.20,UTR_OVER_002",
                f"{ord_short},cashfree,CARD,10000,175,31.50,9643.50,UTR_SHORT_003",
                f"{ord_orphan},razorpay,CARD,3500,70,12.60,3417.40,UTR_ORPHAN_004",
            ]
            csv_content = ("\n".join(csv_lines) + "\n").encode("utf-8")

            r2 = client.post(
                "/v1/audit/settlement-csv",
                files={"file": ("settlement_batch.csv", csv_content, "text/csv")},
            )
            assert r2.status_code == 200, f"Expected 200, got {r2.status_code}: {r2.text}"
            d2 = r2.json()
            lb = d2["leakage_breakdown_inr"]
            assert d2["summary"]["rows_scanned"] == 4, d2
            assert lb["mdr_overcharge_inr"] == 160.0, f"Expected INR 160.0 overcharge (560 - 400), got {lb}"
            print(f"[PASS 2/5] MDR overcharge detected accurately -> INR {lb['mdr_overcharge_inr']}")

            # 3) Short settlement & orphan settlement detection
            assert lb["short_settlement_inr"] == 150.0, f"Expected INR 150.0 short payout, got {lb}"
            orphan_ids = [o["order_id"] for o in d2["findings"]["orphan_settlements"]]
            assert ord_orphan in orphan_ids, d2["findings"]["orphan_settlements"]
            print(
                f"[PASS 3/5] Short settlement (INR {lb['short_settlement_inr']}) & "
                f"orphan settlement ({ord_orphan}) detected"
            )

            # 4) Missing payout detection
            missing_ids = [m["order_id"] for m in d2["findings"]["missing_payouts"]]
            assert ord_missing in missing_ids, f"{ord_missing} not detected in missing_payouts"
            print(
                f"[PASS 4/5] Unsettled captured order detected in missing_payouts -> "
                f"{ord_missing} (total_missing_gmv=INR {lb['missing_payout_gmv_inr']})"
            )

            # 5) Audit run history persisted in storage
            r5 = client.get("/v1/audit/history?limit=10")
            assert r5.status_code == 200, r5.text
            hist = r5.json()
            run_ids = [r["audit_id"] for r in hist["runs"]]
            assert d1["audit_id"] in run_ids and d2["audit_id"] in run_ids, run_ids
            print(
                f"[PASS 5/5] Audit runs persisted & verified via /v1/audit/history "
                f"({hist['storage']}, latest={d2['audit_id']})"
            )
        finally:
            client.portal.call(cleanup_seed_rows, seeded_ids)

    print("\nALL 5 OPTION-4 SETTLEMENT & FEE-LEAK DETECTOR TESTS PASSED!")


if __name__ == "__main__":
    main()
