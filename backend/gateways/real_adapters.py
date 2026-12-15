# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import os
import httpx
from dotenv import load_dotenv

load_dotenv()

MAX_RETRY_ATTEMPTS = 2


class SoftGatewayError(Exception):
    """Timeout or 5xx server error — triggers Auto-Failover."""


class HardDeclineError(Exception):
    """4xx invalid input/card error — stop immediately, never retry."""


async def create_razorpay_order(order_id: str, amount_inr: float) -> dict:
    key_id = os.getenv("RAZORPAY_KEY_ID")
    key_secret = os.getenv("RAZORPAY_KEY_SECRET")

    payload = {
    "amount": int(round(amount_inr * 100)),
    "currency": "INR",
    "receipt": str(order_id)[:40],
}

    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            res = await client.post(
                "https://api.razorpay.com/v1/orders",
                auth=(key_id, key_secret),
                json=payload,
            )
    except (httpx.TimeoutException, httpx.ConnectError) as exc:
        raise SoftGatewayError(f"Razorpay network timeout: {exc}")

    if res.status_code == 200:
        data = res.json()
        return {"gateway": "razorpay", "gateway_order_id": data["id"], "raw": data}
    if res.status_code >= 500 or res.status_code == 429:
        raise SoftGatewayError(f"Razorpay server issue ({res.status_code}): {res.text}")
    raise HardDeclineError(f"Razorpay hard error ({res.status_code}): {res.text}")


async def create_cashfree_order(order_id: str, amount_inr: float, phone: str = "9999999999") -> dict:
    headers = {
        "x-client-id": os.getenv("CASHFREE_APP_ID"),
        "x-client-secret": os.getenv("CASHFREE_SECRET_KEY"),
        "x-api-version": "2023-08-01",
        "Content-Type": "application/json",
    }
    payload = {
        "order_id": order_id,
        "order_amount": round(amount_inr, 2),
        "order_currency": "INR",
        "customer_details": {
            "customer_id": f"cust_{order_id[:12]}",
            "customer_phone": phone,
        },
    }

    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            res = await client.post(
                "https://sandbox.cashfree.com/pg/orders",
                headers=headers,
                json=payload,
            )
    except (httpx.TimeoutException, httpx.ConnectError) as exc:
        raise SoftGatewayError(f"Cashfree network timeout: {exc}")

    if res.status_code == 200:
        data = res.json()
        return {
            "gateway": "cashfree",
            "gateway_order_id": data.get("cf_order_id"),
            "payment_session_id": data.get("payment_session_id"),
            "raw": data,
        }
    if res.status_code >= 500 or res.status_code == 429:
        raise SoftGatewayError(f"Cashfree server issue ({res.status_code}): {res.text}")
    raise HardDeclineError(f"Cashfree hard error ({res.status_code}): {res.text}")