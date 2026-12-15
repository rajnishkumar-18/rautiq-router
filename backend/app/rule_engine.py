# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
"""
Hot-Reloadable Dynamic Merchant Rule Engine for Rautiq.
Syncs merchant routing policies across PolicyStore, Redis (optional), and Rust hot-path sidecar.
"""
from __future__ import annotations

import json
import os
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

import httpx
from pydantic import BaseModel, Field

RUST_ROUTER_URL = os.getenv("RUST_ROUTER_URL", "http://127.0.0.1:8080")
RULES_REDIS_KEY = "rautiq:rules:snapshot:v1"


class DynamicRuleUpsertRequest(BaseModel):
    rule_id: Optional[str] = None
    description: str = Field(..., min_length=2)
    action: str = Field(..., pattern="^(BLOCK_GATEWAY|PREFER_GATEWAY)$")
    target_gateway: str = Field(..., min_length=1)
    min_amount: Optional[float] = None
    max_amount: Optional[float] = None
    max_mdr: Optional[float] = None
    payment_method: Optional[str] = None
    issuer_bank: Optional[str] = None
    bin_prefix: Optional[str] = None
    priority: int = 100
    enabled: bool = True


class HotReloadRuleEngine:
    """Manages live hot-reloadable routing rules on top of PolicyStore."""

    def __init__(self, policy_store: Any) -> None:
        self.policy_store = policy_store
        self.version: int = 1
        self.last_reloaded_at: float = time.time()
        # Extra metadata keyed by rule_id (max_amount, bin_prefix, priority)
        self._meta: Dict[str, Dict[str, Any]] = {}

    def _to_merchant_rule(self, req: DynamicRuleUpsertRequest, merchant_rule_cls: Any) -> Any:
        rid = (req.rule_id or "").strip() or f"rule_{uuid.uuid4().hex[:8]}"
        pm = req.payment_method.strip().upper() if req.payment_method else None
        if pm not in ("UPI", "CARD", "NETBANKING"):
            pm = None

        self._meta[rid] = {
            "max_amount": req.max_amount,
            "bin_prefix": (req.bin_prefix or "").strip()[:6] or None,
            "priority": int(req.priority),
        }

        return merchant_rule_cls(
            rule_id=rid,
            description=req.description.strip(),
            action=req.action.strip().upper(),
            target_gateway=req.target_gateway.strip().lower(),
            min_amount=req.min_amount,
            max_mdr=req.max_mdr,
            payment_method=pm,
            issuer_bank=req.issuer_bank.strip().upper() if req.issuer_bank else None,
            enabled=bool(req.enabled),
        )

    def list_rules(self) -> List[Dict[str, Any]]:
        ordered = sorted(
            getattr(self.policy_store, "rules", []),
            key=lambda r: self._meta.get(r.rule_id, {}).get("priority", 100),
        )
        out: List[Dict[str, Any]] = []
        for r in ordered:
            m = self._meta.get(r.rule_id, {})
            out.append(
                {
                    "rule_id": r.rule_id,
                    "description": r.description,
                    "action": r.action,
                    "target_gateway": r.target_gateway,
                    "min_amount": r.min_amount,
                    "max_amount": m.get("max_amount"),
                    "max_mdr": r.max_mdr,
                    "payment_method": r.payment_method,
                    "issuer_bank": r.issuer_bank,
                    "bin_prefix": m.get("bin_prefix"),
                    "priority": m.get("priority", 100),
                    "enabled": r.enabled,
                }
            )
        return out

    async def upsert_rule(
        self,
        req: DynamicRuleUpsertRequest,
        merchant_rule_cls: Any,
        redis_client: Any = None,
    ) -> Dict[str, Any]:
        rule_obj = self._to_merchant_rule(req, merchant_rule_cls)
        self.policy_store.add_rule(rule_obj)
        self.version += 1
        self.last_reloaded_at = time.time()
        await self.persist_and_sync(redis_client=redis_client)
        m = self._meta.get(rule_obj.rule_id, {})
        return {
            "rule_id": rule_obj.rule_id,
            "description": rule_obj.description,
            "action": rule_obj.action,
            "target_gateway": rule_obj.target_gateway,
            "min_amount": rule_obj.min_amount,
            "max_amount": m.get("max_amount"),
            "max_mdr": rule_obj.max_mdr,
            "payment_method": rule_obj.payment_method,
            "issuer_bank": rule_obj.issuer_bank,
            "bin_prefix": m.get("bin_prefix"),
            "priority": m.get("priority", 100),
            "enabled": rule_obj.enabled,
            "rule_version": self.version,
        }

    async def delete_rule(self, rule_id: str, redis_client: Any = None) -> bool:
        before = len(getattr(self.policy_store, "rules", []))
        self.policy_store.rules = [
            r for r in getattr(self.policy_store, "rules", []) if r.rule_id != rule_id
        ]
        self._meta.pop(rule_id, None)
        after = len(getattr(self.policy_store, "rules", []))
        if after == before:
            return False
        self.version += 1
        self.last_reloaded_at = time.time()
        await self.persist_and_sync(redis_client=redis_client)
        return True

    async def reload_from_redis(
        self, merchant_rule_cls: Any, redis_client: Any = None
    ) -> Dict[str, Any]:
        if redis_client is not None:
            try:
                raw = await redis_client.get(RULES_REDIS_KEY)
                if raw:
                    snap = json.loads(raw)
                    loaded = 0
                    self.policy_store.clear_rules()
                    self._meta.clear()
                    for item in snap.get("rules", []):
                        req = DynamicRuleUpsertRequest(**item)
                        self.policy_store.add_rule(self._to_merchant_rule(req, merchant_rule_cls))
                        loaded += 1
                    self.version = max(self.version + 1, int(snap.get("version", self.version)))
                    self.last_reloaded_at = time.time()
                    await self.sync_to_rust()
                    return {
                        "status": "reloaded_from_redis",
                        "rule_version": self.version,
                        "rules_count": loaded,
                    }
            except Exception:
                pass

        self.version += 1
        self.last_reloaded_at = time.time()
        await self.sync_to_rust()
        return {
            "status": "reloaded_local_and_rust_synced",
            "rule_version": self.version,
            "rules_count": len(getattr(self.policy_store, "rules", [])),
        }

    def evaluate_with_meta(
        self,
        ctx: Any,
        candidates: List[str],
        mdr_rates: Optional[Dict[str, float]] = None,
    ) -> Tuple[List[str], List[str], List[str]]:
        rates = mdr_rates or {g: 0.018 for g in candidates}
        filtered, preferred, notes = self.policy_store.evaluate(ctx, candidates, rates)

        # Apply extra metadata filters (max_amount & bin_prefix) cleanly
        ctx_bin = (getattr(ctx, "bin_prefix", None) or "").strip()
        extra_blocked = set()
        for r in getattr(self.policy_store, "rules", []):
            if not r.enabled or r.action != "BLOCK_GATEWAY":
                continue
            m = self._meta.get(r.rule_id, {})
            max_amt = m.get("max_amount")
            r_bin = m.get("bin_prefix")
            amt_ok = True if r.min_amount is None else float(ctx.amount) >= float(r.min_amount)
            max_ok = True if max_amt is None else float(ctx.amount) <= float(max_amt)
            pm_ok = True if r.payment_method is None else str(ctx.payment_method).upper() == str(r.payment_method).upper()
            bank_ok = True if r.issuer_bank is None else str(getattr(ctx, "issuer_bank", "")).upper() == str(r.issuer_bank).upper()
            bin_ok = True if not r_bin else (ctx_bin.startswith(r_bin))
            if amt_ok and max_ok and pm_ok and bank_ok and bin_ok:
                extra_blocked.add(r.target_gateway.lower())

        if extra_blocked:
            after_block = [g for g in filtered if g not in extra_blocked]
            if after_block:
                filtered = after_block
                notes.append(f"Applied extended rule filter blocking {sorted(extra_blocked)}")

        # Deduplicate preferred while preserving order
        dedup_pref: List[str] = []
        for p in preferred:
            if p in filtered and p not in dedup_pref:
                dedup_pref.append(p)
        return filtered, dedup_pref, notes

    async def persist_and_sync(self, redis_client: Any = None) -> None:
        if redis_client is not None:
            try:
                snap = json.dumps({"version": self.version, "rules": self.list_rules()})
                await redis_client.set(RULES_REDIS_KEY, snap, ex=86400)
            except Exception:
                pass
        await self.sync_to_rust()

    async def sync_to_rust(self) -> bool:
        blocked: List[str] = []
        preferred: List[str] = []
        for r in self.list_rules():
            if not r.get("enabled", True):
                continue
            gw = str(r["target_gateway"]).lower()
            if r["action"] == "BLOCK_GATEWAY" and gw not in blocked:
                blocked.append(gw)
            elif r["action"] == "PREFER_GATEWAY" and gw not in preferred:
                preferred.append(gw)
        try:
            async with httpx.AsyncClient(timeout=0.2) as client:
                res = await client.post(
                    f"{RUST_ROUTER_URL}/v1/sync-rules",
                    json={
                        "version": self.version,
                        "blocked_gateways": blocked,
                        "preferred_gateways": preferred,
                    },
                )
                return res.status_code == 200
        except Exception:
            return False
