# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import asyncio
import os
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

    async def close(self) -> None:
        if self._sync_task:
            self._sync_task.cancel()
        if self.redis_client:
            await self.redis_client.aclose()
        if self.pg_pool:
            await self.pg_pool.close()