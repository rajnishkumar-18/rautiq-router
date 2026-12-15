# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
"""
End-to-End Signed Webhook, Deduplication, Closed-Loop Bandit Sync,
and Cross-Attempt Double-Capture Guard Verification Suite.
"""
import base64
import hashlib
import hmac
import json
import os
import sys
import time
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

# Fallback secrets only if local .env has none (never prints real secrets)
if not os.getenv("RAZORPAY_WEBHOOK_SECRET") and not os.getenv("RAZORPAY_KEY_SECRET"):
    os.environ["RAZORPAY_WEBHOOK_SECRET"] = "rautiq_test_rzp_secret"
if not os.getenv("CASHFREE_WEBHOOK_SECRET") and not os.getenv("CASHFREE_SECRET_KEY"):
    os.environ["CASHFREE_WEBHOOK_SECRET"] = "rautiq_test_cf_secret"

from fastapi.testclient import TestClient
from backend.app.main import app
from backend.app.webhooks import get_cashfree_webhook_secret, get_razorpay_webhook_secret


def sign_razorpay(raw: bytes, secret: str) -> str:
    return hmac.new(secret.encode("utf-8"), raw, hashlib.sha256).hexdigest()


def sign_cashfree(raw: bytes, ts: str, secret: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), ts.encode("utf-8") + raw, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


def main() -> None:
    rzp_secret = get_razorpay_webhook_secret()
    cf_secret = get_cashfree_webhook_secret()
    uid = uuid.uuid4().hex[:8]
    base_order = f"ord_e2e_{uid}"
    failover_order = f"{base_order}_r1"

    with TestClient(app) as client:
        # 1) Invalid Razorpay signature -> 401
        bad_rzp_body = json.dumps({"event": "payment.captured"}).encode("utf-8")
        r1 = client.post(
            "/v1/webhooks/razorpay",
            content=bad_rzp_body,
            headers={"Content-Type": "application/json", "X-Razorpay-Signature": "bad_sig_000"},
        )
        assert r1.status_code == 401, f"Expected 401 for bad Razorpay sig, got {r1.status_code}: {r1.text}"
        print("[PASS 1/6] Invalid Razorpay signature rejected -> 401")

        # 2) Stale Cashfree timestamp (replay attack) -> 401
        stale_ts = str(int(time.time()) - 900)
        cf_stale_body = json.dumps({"type": "PAYMENT_SUCCESS_WEBHOOK", "data": {}}).encode("utf-8")
        r2 = client.post(
            "/v1/webhooks/cashfree",
            content=cf_stale_body,
            headers={
                "Content-Type": "application/json",
                "x-webhook-timestamp": stale_ts,
                "x-webhook-signature": sign_cashfree(cf_stale_body, stale_ts, cf_secret),
            },
        )
        assert r2.status_code == 401, f"Expected 401 for stale Cashfree ts, got {r2.status_code}: {r2.text}"
        print("[PASS 2/6] Stale Cashfree webhook timestamp rejected (replay guard) -> 401")

        # 3) Valid signed Razorpay capture on failover attempt (_r1) -> reconciled + Bandit/Rust sync
        rzp_evt_id = f"evt_rzp_{uid}"
        rzp_payload = {
            "event": "payment.captured",
            "payload": {
                "payment": {
                    "entity": {
                        "id": f"pay_rzp_{uid}",
                        "order_id": f"order_rzp_{uid}",
                        "amount": 49900,
                        "method": "upi",
                        "bank": "HDFC",
                        "notes": {"order_id": failover_order},
                    }
                }
            },
        }
        rzp_raw = json.dumps(rzp_payload, separators=(",", ":")).encode("utf-8")
        rzp_headers = {
            "Content-Type": "application/json",
            "X-Razorpay-Signature": sign_razorpay(rzp_raw, rzp_secret),
            "X-Razorpay-Event-Id": rzp_evt_id,
        }
        r3 = client.post("/v1/webhooks/razorpay", content=rzp_raw, headers=rzp_headers)
        assert r3.status_code == 200, f"Expected 200, got {r3.status_code}: {r3.text}"
        d3 = r3.json()
        assert d3["status"] == "reconciled" and d3["action"] == "CAPTURED", d3
        assert d3["bandit_rust_synced"] is True and d3["computed_reward"] is not None, d3
        print(
            f"[PASS 3/6] Signed Razorpay failover capture reconciled -> "
            f"order={d3['order_id']}, reward={d3['computed_reward']}, rust_circuit_open={d3['rust_circuit_open']}"
        )

        # 4) Duplicate replay of same Razorpay event -> idempotent no-op
        r4 = client.post("/v1/webhooks/razorpay", content=rzp_raw, headers=rzp_headers)
        assert r4.status_code == 200, f"Expected 200, got {r4.status_code}: {r4.text}"
        d4 = r4.json()
        assert d4["status"] == "duplicate_ignored" and d4["idempotent"] is True, d4
        print(f"[PASS 4/6] Duplicate webhook replay ignored idempotently -> event_id={d4['event_id']}")

        # 5) Late Cashfree capture on parent order -> Cross-Attempt Double-Capture Guard + Auto-Refund
        fresh_ts = str(int(time.time()))
        cf_payload = {
            "type": "PAYMENT_SUCCESS_WEBHOOK",
            "data": {
                "order": {"order_id": base_order, "order_amount": 499.0},
                "payment": {
                    "cf_payment_id": f"cf_pay_{uid}",
                    "payment_status": "SUCCESS",
                    "payment_amount": 499.0,
                    "payment_method": {"upi": {"upi_id": "test@upi"}},
                },
            },
        }
        cf_raw = json.dumps(cf_payload, separators=(",", ":")).encode("utf-8")
        r5 = client.post(
            "/v1/webhooks/cashfree",
            content=cf_raw,
            headers={
                "Content-Type": "application/json",
                "x-webhook-timestamp": fresh_ts,
                "x-webhook-signature": sign_cashfree(cf_raw, fresh_ts, cf_secret),
                "x-idempotency-key": f"evt_cf_{uid}",
            },
        )
        assert r5.status_code == 200, f"Expected 200, got {r5.status_code}: {r5.text}"
        d5 = r5.json()
        assert d5["status"] == "duplicate_capture_guarded", d5
        assert d5["action"] == "DUPLICATE_CAPTURE_REFUND_REQUIRED", d5
        assert d5["primary_tx_id"] == failover_order and d5["duplicate_tx_id"] == base_order, d5
        assert d5["refund"]["refund_status"] == "QUEUED_FOR_AUTO_REFUND", d5
        print(
            f"[PASS 5/6] Cross-Attempt Double-Capture Guard triggered -> "
            f"primary={d5['primary_gateway']}({d5['primary_tx_id']}), "
            f"duplicate={d5['duplicate_gateway']}({d5['duplicate_tx_id']}), "
            f"refund={d5['refund']['refund_status']} ({d5['refund']['refund_reference']})"
        )

        # 6) Signed failure webhook -> Closed-Loop Bandit penalty + reconciliation status check
        fail_order = f"ord_fail_{uid}"
        rzp_fail_payload = {
            "event": "payment.failed",
            "payload": {
                "payment": {
                    "entity": {
                        "id": f"pay_fail_{uid}",
                        "order_id": f"order_fail_{uid}",
                        "amount": 120000,
                        "method": "card",
                        "bank": "ICICI",
                        "error_code": "GATEWAY_TIMEOUT",
                        "notes": {"order_id": fail_order},
                    }
                }
            },
        }
        rzp_fail_raw = json.dumps(rzp_fail_payload, separators=(",", ":")).encode("utf-8")
        r6 = client.post(
            "/v1/webhooks/razorpay",
            content=rzp_fail_raw,
            headers={
                "Content-Type": "application/json",
                "X-Razorpay-Signature": sign_razorpay(rzp_fail_raw, rzp_secret),
                "X-Razorpay-Event-Id": f"evt_rzp_fail_{uid}",
            },
        )
        assert r6.status_code == 200, f"Expected 200, got {r6.status_code}: {r6.text}"
        d6 = r6.json()
        assert d6["status"] == "reconciled" and d6["action"] == "FAILED" and d6["bandit_rust_synced"] is True, d6

        r_stat = client.get("/v1/reconciliation/status?limit=5")
        assert r_stat.status_code == 200, r_stat.text
        stat = r_stat.json()
        alert_ids = [a["alert_id"] for a in stat["duplicate_capture_alerts"]]
        assert d5["alert_id"] in alert_ids, f"Alert {d5['alert_id']} not found in reconciliation status"
        print(
            f"[PASS 6/6] Verified failure synced (reward={d6['computed_reward']}) & "
            f"/v1/reconciliation/status confirmed alert in {stat['storage']}"
        )

    print("\nALL 6 OPTION-1 SIGNED WEBHOOK & DOUBLE-CAPTURE TESTS PASSED!")


if __name__ == "__main__":
    main()
