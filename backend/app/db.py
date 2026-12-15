# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import asyncio
import json
import os
import re
import uuid
from typing import Any, Dict, Optional

import asyncpg
import redis.asyncio as aioredis
from dotenv import load_dotenv

load_dotenv()

LUA_UPDATE_STATS = """
local key = KEYS[1]
local reward = tonumber(ARGV[1])
local success = tonumber(ARGV[2])
local latency = tonumber(ARGV[3])

redis.call("HINCRBY", key, "total_txns", 1)
redis.call("HINCRBY", key, "success_txns", success)
redis.call("HINCRBYFLOAT", key, "reward_sum", reward)
redis.call("HINCRBYFLOAT", key, "latency_sum", latency)
return 1
"""


class StateStore:
    def __init__(self) -> None:
        self.redis_url: Optional[str] = os.getenv("REDIS_URL")
        raw_db_url: Optional[str] = os.getenv("DATABASE_URL")
        self.database_url: Optional[str] = (
            raw_db_url.replace("postgres://", "postgresql://", 1) if raw_db_url else None
        )
        self.redis_client: Optional[aioredis.Redis] = None
        self.lua_script = None
        self.pg_pool: Optional[asyncpg.Pool] = None

        self.local_stats: Dict[str, Dict[str, float]] = {}
        self._lock = asyncio.Lock()
        self._sync_task: Optional[asyncio.Task] = None

    async def connect(self, initial_gateways: list[str]) -> None:
        for gw in initial_gateways:
            self.local_stats.setdefault(
                gw,
                {"total_txns": 0.0, "success_txns": 0.0, "reward_sum": 0.0, "latency_sum": 0.0},
            )

        if self.redis_url:
            self.redis_client = aioredis.from_url(self.redis_url, decode_responses=True)
            self.lua_script = self.redis_client.register_script(LUA_UPDATE_STATS)
            self._sync_task = asyncio.create_task(self._sync_loop())

        if self.database_url:
            self.pg_pool = await asyncpg.create_pool(self.database_url, min_size=1, max_size=5)
            await self._init_postgres_schema()

    async def _init_postgres_schema(self) -> None:
        if not self.pg_pool:
            return
        async with self.pg_pool.acquire() as conn:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS routing_logs (
                    id SERIAL PRIMARY KEY,
                    transaction_id TEXT NOT NULL,
                    gateway TEXT NOT NULL,
                    payment_method TEXT NOT NULL,
                    issuer_bank TEXT NOT NULL,
                    amount DOUBLE PRECISION NOT NULL,
                    is_success BOOLEAN NOT NULL,
                    gateway_latency_ms DOUBLE PRECISION NOT NULL,
                    error_code TEXT,
                    reward DOUBLE PRECISION NOT NULL,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS payment_transactions (
                    id TEXT PRIMARY KEY,
                    idempotency_key TEXT UNIQUE NOT NULL,
                    amount_inr DOUBLE PRECISION NOT NULL,
                    bin_prefix VARCHAR(6),
                    mcc VARCHAR(4) DEFAULT '5411',
                    selected_gateway TEXT NOT NULL,
                    gateway_order_id TEXT,
                    status TEXT DEFAULT 'INITIATED',
                    attempt_count INTEGER DEFAULT 1,
                    error_reason TEXT,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )
            await conn.execute(
                """
                ALTER TABLE payment_transactions
                    ADD COLUMN IF NOT EXISTS parent_order_id TEXT;
                ALTER TABLE payment_transactions
                    ADD COLUMN IF NOT EXISTS gateway_payment_id TEXT;
                CREATE INDEX IF NOT EXISTS idx_payment_tx_parent_order
                    ON payment_transactions (parent_order_id);
                CREATE INDEX IF NOT EXISTS idx_payment_tx_gw_order
                    ON payment_transactions (gateway_order_id);
                CREATE TABLE IF NOT EXISTS webhook_events (
                    event_id TEXT PRIMARY KEY,
                    gateway TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    order_id TEXT,
                    base_order_id TEXT,
                    gateway_payment_id TEXT,
                    payload_hash TEXT NOT NULL,
                    received_at TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE TABLE IF NOT EXISTS duplicate_capture_alerts (
                    alert_id TEXT PRIMARY KEY,
                    base_order_id TEXT NOT NULL,
                    primary_tx_id TEXT NOT NULL,
                    primary_gateway TEXT NOT NULL,
                    primary_payment_id TEXT,
                    duplicate_tx_id TEXT NOT NULL,
                    duplicate_gateway TEXT NOT NULL,
                    duplicate_payment_id TEXT,
                    amount_inr DOUBLE PRECISION NOT NULL,
                    refund_status TEXT DEFAULT 'PENDING',
                    refund_reference TEXT,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE TABLE IF NOT EXISTS settlement_audit_runs (
                    audit_id TEXT PRIMARY KEY,
                    audit_type TEXT NOT NULL,
                    total_rows INTEGER NOT NULL,
                    total_leakage_inr DOUBLE PRECISION NOT NULL,
                    summary_json TEXT NOT NULL,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                );
                """
            )

    async def _sync_loop(self) -> None:
        while True:
            try:
                if self.redis_client:
                    for gw in list(self.local_stats.keys()):
                        raw = await self.redis_client.hgetall(f"bandit:gw:{gw}")
                        if raw:
                            self.local_stats[gw] = {
                                "total_txns": float(raw.get("total_txns", 0)),
                                "success_txns": float(raw.get("success_txns", 0)),
                                "reward_sum": float(raw.get("reward_sum", 0)),
                                "latency_sum": float(raw.get("latency_sum", 0)),
                            }
            except Exception:
                pass
            await asyncio.sleep(0.5)

    def register_gateway(self, gw: str) -> None:
        self.local_stats.setdefault(
            gw,
            {"total_txns": 0.0, "success_txns": 0.0, "reward_sum": 0.0, "latency_sum": 0.0},
        )

    def get_cached_stats(self, gw: str) -> Dict[str, float]:
        return self.local_stats.get(
            gw,
            {"total_txns": 0.0, "success_txns": 0.0, "reward_sum": 0.0, "latency_sum": 0.0},
        )

    async def atomic_update_gateway(
        self, gateway: str, reward: float, is_success: bool, latency_ms: float
    ) -> None:
        success_int = 1 if is_success else 0
        async with self._lock:
            stats = self.local_stats.setdefault(
                gateway,
                {"total_txns": 0.0, "success_txns": 0.0, "reward_sum": 0.0, "latency_sum": 0.0},
            )
            stats["total_txns"] += 1.0
            stats["success_txns"] += float(success_int)
            stats["reward_sum"] += reward
            stats["latency_sum"] += latency_ms

        if self.redis_client and self.lua_script:
            try:
                await self.lua_script(
                    keys=[f"bandit:gw:{gateway}"],
                    args=[reward, success_int, latency_ms],
                )
            except Exception:
                pass

    async def acquire_idempotency_lock(self, idempotency_key: str, ttl_seconds: int = 30) -> bool:
        if not self.redis_client:
            return True
        locked = await self.redis_client.set(
            f"lock:pay:{idempotency_key}", "1", nx=True, ex=ttl_seconds
        )
        return bool(locked)

    async def record_gateway_failure(
        self, gateway: str, bin_prefix: str = "ALL", window_sec: int = 60
    ) -> int:
        if not self.redis_client:
            return 0
        key = f"fail:{gateway}:{bin_prefix}"
        count = await self.redis_client.incr(key)
        if count == 1:
            await self.redis_client.expire(key, window_sec)
        return int(count)

    async def is_gateway_tripped(
        self, gateway: str, bin_prefix: str = "ALL", threshold: int = 3
    ) -> bool:
        if not self.redis_client:
            return False
        val = await self.redis_client.get(f"fail:{gateway}:{bin_prefix}")
        return int(val) >= threshold if val else False

    async def create_payment_transaction(
        self,
        tx_id: str,
        idempotency_key: str,
        amount_inr: float,
        selected_gateway: str,
        bin_prefix: Optional[str] = None,
        mcc: str = "5411",
        gateway_order_id: Optional[str] = None,
        status: str = "INITIATED",
    ) -> Optional[Dict[str, Any]]:
        if not self.pg_pool:
            return None
        async with self.pg_pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO payment_transactions (
                    id, idempotency_key, amount_inr, bin_prefix, mcc,
                    selected_gateway, gateway_order_id, status
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING *
                """,
                tx_id,
                idempotency_key,
                amount_inr,
                bin_prefix[:6] if bin_prefix else None,
                mcc,
                selected_gateway,
                gateway_order_id,
                status,
            )
            if row:
                return dict(row)
            existing = await conn.fetchrow(
                "SELECT * FROM payment_transactions WHERE idempotency_key = $1",
                idempotency_key,
            )
            return dict(existing) if existing else None

    async def update_payment_status_locked(
        self,
        tx_id: str,
        new_status: str,
        gateway_order_id: Optional[str] = None,
        error_reason: Optional[str] = None,
        increment_attempt: bool = False,
    ) -> Optional[Dict[str, Any]]:
        if not self.pg_pool:
            return None
        async with self.pg_pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "SELECT * FROM payment_transactions WHERE id = $1 FOR UPDATE",
                    tx_id,
                )
                if not row:
                    return None
                if row["status"] == "SUCCESS":
                    return dict(row)

                updated = await conn.fetchrow(
                    """
                    UPDATE payment_transactions
                    SET status = $2,
                        gateway_order_id = COALESCE($3, gateway_order_id),
                        error_reason = COALESCE($4, error_reason),
                        attempt_count = attempt_count + $5,
                        updated_at = NOW()
                    WHERE id = $1
                    RETURNING *
                    """,
                    tx_id,
                    new_status,
                    gateway_order_id,
                    error_reason,
                    1 if increment_attempt else 0,
                )
                return dict(updated) if updated else None

    async def log_to_postgres(
        self,
        transaction_id: str,
        gateway: str,
        payment_method: str,
        issuer_bank: str,
        amount: float,
        is_success: bool,
        gateway_latency_ms: float,
        error_code: Optional[str],
        reward: float,
    ) -> None:
        if not self.pg_pool:
            return
        try:
            async with self.pg_pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO routing_logs (
                        transaction_id, gateway, payment_method, issuer_bank,
                        amount, is_success, gateway_latency_ms, error_code, reward
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                    """,
                    transaction_id,
                    gateway,
                    payment_method,
                    issuer_bank,
                    amount,
                    is_success,
                    gateway_latency_ms,
                    error_code,
                    reward,
                )
        except Exception:
            pass

    def _ensure_reconcile_mem(self) -> None:
        if not hasattr(self, "_mem_webhook_events"):
            self._mem_webhook_events: Dict[str, Dict[str, Any]] = {}
        if not hasattr(self, "_mem_txs"):
            self._mem_txs: Dict[str, Dict[str, Any]] = {}
        if not hasattr(self, "_mem_duplicate_alerts"):
            self._mem_duplicate_alerts: Dict[str, Dict[str, Any]] = {}

    async def record_webhook_event_once(
        self,
        event_id: str,
        gateway: str,
        event_type: str,
        order_id: str,
        base_order_id: str,
        gateway_payment_id: Optional[str],
        payload_hash: str,
        ttl_seconds: int = 86400,
    ) -> bool:
        """Atomic webhook deduplication via Redis NX + Postgres ON CONFLICT (with RAM fallback)."""
        self._ensure_reconcile_mem()
        redis_key = f"rautiq:wh:evt:{gateway}:{event_id}"

        if self.redis_client:
            try:
                acquired = await self.redis_client.set(redis_key, "1", nx=True, ex=ttl_seconds)
                if not acquired:
                    return False
            except Exception:
                pass

        if self.pg_pool:
            async with self.pg_pool.acquire() as conn:
                inserted = await conn.fetchval(
                    """
                    INSERT INTO webhook_events (
                        event_id, gateway, event_type, order_id, base_order_id,
                        gateway_payment_id, payload_hash
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    event_id,
                    gateway,
                    event_type,
                    order_id,
                    base_order_id,
                    gateway_payment_id,
                    payload_hash,
                )
                return inserted is not None

        if event_id in self._mem_webhook_events:
            return False
        self._mem_webhook_events[event_id] = {
            "event_id": event_id,
            "gateway": gateway,
            "event_type": event_type,
            "order_id": order_id,
            "base_order_id": base_order_id,
            "gateway_payment_id": gateway_payment_id,
            "payload_hash": payload_hash,
        }
        return True

    async def reconcile_webhook_payment(
        self,
        order_id: str,
        base_order_id: str,
        gateway: str,
        canonical_status: str,
        amount_inr: float,
        gateway_order_id: Optional[str] = None,
        gateway_payment_id: Optional[str] = None,
        error_reason: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Idempotent webhook reconciliation with Cross-Attempt Double-Capture Guard.
        Uses pg_advisory_xact_lock on base_order_id to serialize concurrent sibling webhooks.
        """
        self._ensure_reconcile_mem()

        if self.pg_pool:
            async with self.pg_pool.acquire() as conn:
                async with conn.transaction():
                    # Resolve gateway_order_id -> internal tx_id if needed
                    lookup = await conn.fetchrow(
                        """
                        SELECT id, parent_order_id
                        FROM payment_transactions
                        WHERE id = $1 OR ($2::text IS NOT NULL AND gateway_order_id = $2)
                        LIMIT 1
                        """,
                        order_id,
                        gateway_order_id,
                    )
                    resolved_tx_id = lookup["id"] if lookup else order_id
                    resolved_base = (
                        (lookup["parent_order_id"] if lookup and lookup["parent_order_id"] else None)
                        or re.sub(r"_r\d+$", "", resolved_tx_id)
                        or base_order_id
                    )

                    # Serialize all attempts for the same base_order_id across workers
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtext($1)::bigint)",
                        resolved_base,
                    )

                    row = await conn.fetchrow(
                        "SELECT * FROM payment_transactions WHERE id = $1 FOR UPDATE",
                        resolved_tx_id,
                    )
                    if not row:
                        row = await conn.fetchrow(
                            """
                            INSERT INTO payment_transactions (
                                id, idempotency_key, amount_inr, selected_gateway,
                                gateway_order_id, status, parent_order_id, gateway_payment_id
                            )
                            VALUES ($1, $2, $3, $4, $5, 'PROCESSING', $6, $7)
                            ON CONFLICT (id) DO UPDATE
                            SET gateway_order_id = COALESCE(EXCLUDED.gateway_order_id, payment_transactions.gateway_order_id),
                                parent_order_id = COALESCE(payment_transactions.parent_order_id, EXCLUDED.parent_order_id)
                            RETURNING *
                            """,
                            resolved_tx_id,
                            f"wh_{gateway}_{resolved_tx_id}",
                            amount_inr if amount_inr > 0 else 0.0,
                            gateway,
                            gateway_order_id,
                            resolved_base,
                            gateway_payment_id,
                        )

                    cur_status = row["status"]
                    tx_amount = float(row["amount_inr"] or amount_inr or 0.0)

                    if canonical_status == "SUCCESS":
                        if cur_status == "SUCCESS":
                            return {
                                "action": "ALREADY_CAPTURED",
                                "state_changed": False,
                                "tx_id": resolved_tx_id,
                                "base_order_id": resolved_base,
                                "amount_inr": tx_amount,
                                "bin_prefix": row["bin_prefix"],
                                "mcc": row["mcc"],
                            }

                        # Cross-Attempt Double-Capture Check across sibling attempts (e.g., ord_1 & ord_1_r1)
                        sibling = await conn.fetchrow(
                            """
                            SELECT id, selected_gateway, gateway_payment_id
                            FROM payment_transactions
                            WHERE COALESCE(parent_order_id, regexp_replace(id, '_r[0-9]+$', '')) = $1
                              AND status = 'SUCCESS'
                              AND id <> $2
                            LIMIT 1
                            """,
                            resolved_base,
                            resolved_tx_id,
                        )
                        if sibling:
                            alert_id = f"dca_{uuid.uuid4().hex[:14]}"
                            reason = (
                                f"Double capture detected: primary succeeded on {sibling['id']} "
                                f"({sibling['selected_gateway']}); duplicate captured on {resolved_tx_id} ({gateway})"
                            )
                            await conn.execute(
                                """
                                UPDATE payment_transactions
                                SET status = 'DUPLICATE_CAPTURE_REFUND_REQUIRED',
                                    parent_order_id = $2,
                                    gateway_payment_id = COALESCE($3, gateway_payment_id),
                                    error_reason = $4,
                                    updated_at = NOW()
                                WHERE id = $1
                                """,
                                resolved_tx_id,
                                resolved_base,
                                gateway_payment_id,
                                reason,
                            )
                            await conn.execute(
                                """
                                INSERT INTO duplicate_capture_alerts (
                                    alert_id, base_order_id, primary_tx_id, primary_gateway,
                                    primary_payment_id, duplicate_tx_id, duplicate_gateway,
                                    duplicate_payment_id, amount_inr, refund_status
                                )
                                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'PENDING')
                                """,
                                alert_id,
                                resolved_base,
                                sibling["id"],
                                sibling["selected_gateway"],
                                sibling["gateway_payment_id"],
                                resolved_tx_id,
                                gateway,
                                gateway_payment_id,
                                tx_amount,
                            )
                            return {
                                "action": "DUPLICATE_CAPTURE_REFUND_REQUIRED",
                                "state_changed": True,
                                "tx_id": resolved_tx_id,
                                "base_order_id": resolved_base,
                                "amount_inr": tx_amount,
                                "bin_prefix": row["bin_prefix"],
                                "mcc": row["mcc"],
                                "duplicate_alert": {
                                    "alert_id": alert_id,
                                    "primary_tx_id": sibling["id"],
                                    "primary_gateway": sibling["selected_gateway"],
                                    "primary_payment_id": sibling["gateway_payment_id"],
                                    "duplicate_tx_id": resolved_tx_id,
                                    "duplicate_gateway": gateway,
                                    "duplicate_payment_id": gateway_payment_id,
                                },
                            }

                        await conn.execute(
                            """
                            UPDATE payment_transactions
                            SET status = 'SUCCESS',
                                parent_order_id = $2,
                                gateway_order_id = COALESCE($3, gateway_order_id),
                                gateway_payment_id = COALESCE($4, gateway_payment_id),
                                updated_at = NOW()
                            WHERE id = $1
                            """,
                            resolved_tx_id,
                            resolved_base,
                            gateway_order_id,
                            gateway_payment_id,
                        )
                        return {
                            "action": "CAPTURED",
                            "state_changed": True,
                            "tx_id": resolved_tx_id,
                            "base_order_id": resolved_base,
                            "amount_inr": tx_amount,
                            "bin_prefix": row["bin_prefix"],
                            "mcc": row["mcc"],
                        }

                    if canonical_status == "FAILED":
                        if cur_status in ("SUCCESS", "DUPLICATE_CAPTURE_REFUND_REQUIRED", "REFUNDED"):
                            return {
                                "action": "IGNORED_TERMINAL_STATE",
                                "state_changed": False,
                                "tx_id": resolved_tx_id,
                                "base_order_id": resolved_base,
                                "amount_inr": tx_amount,
                                "bin_prefix": row["bin_prefix"],
                                "mcc": row["mcc"],
                            }
                        await conn.execute(
                            """
                            UPDATE payment_transactions
                            SET status = 'FAILED',
                                parent_order_id = $2,
                                gateway_payment_id = COALESCE($3, gateway_payment_id),
                                error_reason = COALESCE($4, error_reason),
                                updated_at = NOW()
                            WHERE id = $1
                            """,
                            resolved_tx_id,
                            resolved_base,
                            gateway_payment_id,
                            error_reason,
                        )
                        return {
                            "action": "FAILED",
                            "state_changed": cur_status != "FAILED",
                            "tx_id": resolved_tx_id,
                            "base_order_id": resolved_base,
                            "amount_inr": tx_amount,
                            "bin_prefix": row["bin_prefix"],
                            "mcc": row["mcc"],
                        }

                    if canonical_status == "REFUNDED":
                        await conn.execute(
                            """
                            UPDATE payment_transactions
                            SET status = 'REFUNDED', updated_at = NOW()
                            WHERE id = $1
                            """,
                            resolved_tx_id,
                        )
                        await conn.execute(
                            """
                            UPDATE duplicate_capture_alerts
                            SET refund_status = 'REFUNDED'
                            WHERE duplicate_tx_id = $1
                            """,
                            resolved_tx_id,
                        )
                        return {
                            "action": "REFUNDED",
                            "state_changed": True,
                            "tx_id": resolved_tx_id,
                            "base_order_id": resolved_base,
                            "amount_inr": tx_amount,
                            "bin_prefix": row["bin_prefix"],
                            "mcc": row["mcc"],
                        }

        # Local RAM fallback when pg_pool is not configured
        resolved_tx_id = order_id
        resolved_base = re.sub(r"_r\d+$", "", resolved_tx_id) or base_order_id
        row = self._mem_txs.setdefault(
            resolved_tx_id,
            {
                "id": resolved_tx_id,
                "parent_order_id": resolved_base,
                "selected_gateway": gateway,
                "gateway_order_id": gateway_order_id,
                "gateway_payment_id": gateway_payment_id,
                "amount_inr": amount_inr,
                "status": "PROCESSING",
                "bin_prefix": None,
                "mcc": "5411",
            },
        )
        cur_status = row["status"]
        if canonical_status == "SUCCESS":
            if cur_status == "SUCCESS":
                return {"action": "ALREADY_CAPTURED", "state_changed": False, "tx_id": resolved_tx_id, "base_order_id": resolved_base, "amount_inr": row["amount_inr"], "bin_prefix": None, "mcc": "5411"}
            sibling = next(
                (t for t in self._mem_txs.values() if t["parent_order_id"] == resolved_base and t["status"] == "SUCCESS" and t["id"] != resolved_tx_id),
                None,
            )
            if sibling:
                alert_id = f"dca_{uuid.uuid4().hex[:14]}"
                row["status"] = "DUPLICATE_CAPTURE_REFUND_REQUIRED"
                alert = {
                    "alert_id": alert_id,
                    "base_order_id": resolved_base,
                    "primary_tx_id": sibling["id"],
                    "primary_gateway": sibling["selected_gateway"],
                    "primary_payment_id": sibling.get("gateway_payment_id"),
                    "duplicate_tx_id": resolved_tx_id,
                    "duplicate_gateway": gateway,
                    "duplicate_payment_id": gateway_payment_id,
                    "amount_inr": row["amount_inr"],
                    "refund_status": "PENDING",
                }
                self._mem_duplicate_alerts[alert_id] = alert
                return {"action": "DUPLICATE_CAPTURE_REFUND_REQUIRED", "state_changed": True, "tx_id": resolved_tx_id, "base_order_id": resolved_base, "amount_inr": row["amount_inr"], "bin_prefix": None, "mcc": "5411", "duplicate_alert": alert}
            row["status"] = "SUCCESS"
            row["gateway_payment_id"] = gateway_payment_id
            return {"action": "CAPTURED", "state_changed": True, "tx_id": resolved_tx_id, "base_order_id": resolved_base, "amount_inr": row["amount_inr"], "bin_prefix": None, "mcc": "5411"}

        if canonical_status == "FAILED":
            if cur_status in ("SUCCESS", "DUPLICATE_CAPTURE_REFUND_REQUIRED", "REFUNDED"):
                return {"action": "IGNORED_TERMINAL_STATE", "state_changed": False, "tx_id": resolved_tx_id, "base_order_id": resolved_base, "amount_inr": row["amount_inr"], "bin_prefix": None, "mcc": "5411"}
            changed = cur_status != "FAILED"
            row["status"] = "FAILED"
            return {"action": "FAILED", "state_changed": changed, "tx_id": resolved_tx_id, "base_order_id": resolved_base, "amount_inr": row["amount_inr"], "bin_prefix": None, "mcc": "5411"}

        row["status"] = canonical_status
        return {"action": canonical_status, "state_changed": True, "tx_id": resolved_tx_id, "base_order_id": resolved_base, "amount_inr": row["amount_inr"], "bin_prefix": None, "mcc": "5411"}

    async def update_duplicate_alert_refund_status(
        self, alert_id: str, refund_status: str, refund_reference: str
    ) -> None:
        self._ensure_reconcile_mem()
        if self.pg_pool:
            async with self.pg_pool.acquire() as conn:
                await conn.execute(
                    """
                    UPDATE duplicate_capture_alerts
                    SET refund_status = $2, refund_reference = $3
                    WHERE alert_id = $1
                    """,
                    alert_id,
                    refund_status,
                    refund_reference,
                )
            return
        if alert_id in self._mem_duplicate_alerts:
            self._mem_duplicate_alerts[alert_id]["refund_status"] = refund_status
            self._mem_duplicate_alerts[alert_id]["refund_reference"] = refund_reference

    async def get_reconciliation_summary(self, limit: int = 20) -> Dict[str, Any]:
        self._ensure_reconcile_mem()
        if self.pg_pool:
            async with self.pg_pool.acquire() as conn:
                evts = await conn.fetch(
                    """
                    SELECT event_id, gateway, event_type, order_id, base_order_id,
                           gateway_payment_id, received_at
                    FROM webhook_events
                    ORDER BY received_at DESC
                    LIMIT $1
                    """,
                    limit,
                )
                alerts = await conn.fetch(
                    """
                    SELECT alert_id, base_order_id, primary_tx_id, primary_gateway,
                           duplicate_tx_id, duplicate_gateway, amount_inr,
                           refund_status, refund_reference, created_at
                    FROM duplicate_capture_alerts
                    ORDER BY created_at DESC
                    LIMIT $1
                    """,
                    limit,
                )
                return {
                    "storage": "postgres",
                    "recent_webhook_events": [dict(r) for r in evts],
                    "duplicate_capture_alerts": [dict(r) for r in alerts],
                }
        return {
            "storage": "memory_fallback",
            "recent_webhook_events": list(self._mem_webhook_events.values())[-limit:],
            "duplicate_capture_alerts": list(self._mem_duplicate_alerts.values())[-limit:],
        }

    async def get_live_audit_dataset(self, stale_minutes: int = 30) -> Dict[str, Any]:
        self._ensure_reconcile_mem()
        if not hasattr(self, "_mem_audit_runs"):
            self._mem_audit_runs: List[Dict[str, Any]] = []
        if self.pg_pool:
            async with self.pg_pool.acquire() as conn:
                txs = await conn.fetch(
                    """
                    SELECT id, amount_inr, bin_prefix, mcc, selected_gateway,
                           gateway_order_id, gateway_payment_id, parent_order_id,
                           status, error_reason, created_at, updated_at
                    FROM payment_transactions
                    ORDER BY created_at DESC
                    LIMIT 2000
                    """
                )
                stuck = await conn.fetch(
                    """
                    SELECT id, amount_inr, selected_gateway, gateway_order_id, created_at
                    FROM payment_transactions
                    WHERE status = 'PROCESSING'
                      AND created_at < NOW() - ($1::int * INTERVAL '1 minute')
                    ORDER BY created_at ASC
                    LIMIT 200
                    """,
                    int(max(stale_minutes, 1)),
                )
                alerts = await conn.fetch(
                    """
                    SELECT alert_id, base_order_id, primary_tx_id, primary_gateway,
                           duplicate_tx_id, duplicate_gateway, amount_inr,
                           refund_status, refund_reference, created_at
                    FROM duplicate_capture_alerts
                    ORDER BY created_at DESC
                    LIMIT 500
                    """
                )
                return {
                    "storage": "postgres",
                    "transactions": [dict(r) for r in txs],
                    "stuck_processing": [dict(r) for r in stuck],
                    "duplicate_alerts": [dict(r) for r in alerts],
                }
        return {
            "storage": "memory_fallback",
            "transactions": list(self._mem_txs.values()),
            "stuck_processing": [
                t for t in self._mem_txs.values() if t.get("status") == "PROCESSING"
            ],
            "duplicate_alerts": list(self._mem_duplicate_alerts.values()),
        }

    async def save_settlement_audit_run(
        self,
        audit_id: str,
        audit_type: str,
        total_rows: int,
        total_leakage_inr: float,
        summary: Dict[str, Any],
    ) -> None:
        self._ensure_reconcile_mem()
        if not hasattr(self, "_mem_audit_runs"):
            self._mem_audit_runs = []
        summary_json = json.dumps(summary, default=str)
        if self.pg_pool:
            async with self.pg_pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO settlement_audit_runs (
                        audit_id, audit_type, total_rows, total_leakage_inr, summary_json
                    )
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (audit_id) DO NOTHING
                    """,
                    audit_id,
                    audit_type,
                    int(total_rows),
                    float(total_leakage_inr),
                    summary_json,
                )
            return
        self._mem_audit_runs.append(
            {
                "audit_id": audit_id,
                "audit_type": audit_type,
                "total_rows": int(total_rows),
                "total_leakage_inr": float(total_leakage_inr),
                "summary_json": summary_json,
            }
        )

    async def get_settlement_audit_history(self, limit: int = 20) -> Dict[str, Any]:
        self._ensure_reconcile_mem()
        if not hasattr(self, "_mem_audit_runs"):
            self._mem_audit_runs = []
        if self.pg_pool:
            async with self.pg_pool.acquire() as conn:
                rows = await conn.fetch(
                    """
                    SELECT audit_id, audit_type, total_rows, total_leakage_inr, created_at
                    FROM settlement_audit_runs
                    ORDER BY created_at DESC
                    LIMIT $1
                    """,
                    min(max(int(limit), 1), 100),
                )
                return {"storage": "postgres", "runs": [dict(r) for r in rows]}
        return {
            "storage": "memory_fallback",
            "runs": self._mem_audit_runs[-limit:][::-1],
        }

    async def close(self) -> None:
        if self._sync_task:
            self._sync_task.cancel()
        if self.redis_client:
            await self.redis_client.aclose()
        if self.pg_pool:
            await self.pg_pool.close()