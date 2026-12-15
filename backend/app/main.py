# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import json
import os
from pathlib import Path
from fastapi.responses import FileResponse
import time
import asyncio
import uuid
from pydantic import BaseModel
from backend.app.live_orchestrator import execute_live_payment, sync_pending_orders_worker
from contextlib import asynccontextmanager
from typing import Dict, List

from dotenv import load_dotenv
import inspect
from fastapi import BackgroundTasks, FastAPI, File, Header, HTTPException, UploadFile
from .leak_audit import analyze_payment_csv
from fastapi.middleware.cors import CORSMiddleware

from .bandit_engine import AdaptiveBanditRouter
from .cascade_engine import AutonomousCascadeEngine
from .circuit_breaker import GatewayCircuitBreaker
from .connectors import PaymentConnectorHub
from .copilot_agent import MerchantCopilotAgent, PolicyStore
from .db import StateStore
from .onnx_scorer import OnnxSuccessScorer
from .predictive_radar import PredictiveFailureRadar
from .schemas import (
    ChaosConfigRequest,
    CopilotDiagnoseResponse,
    ExecuteHealingRequest,
    ExecuteHealingResponse,
    FeedbackRequest,
    MaintenanceWindowRequest,
    MerchantPolicyRule,
    NewGatewayRequest,
    PaymentContext,
    PolicyCompileRequest,
    PolicyModeRequest,
    RouteResponse,
)
from .security import ZeroPanPCIMiddleware
from .vault_proxy import VaultTokenProxy

load_dotenv()

state_store = StateStore()
circuit_breaker = GatewayCircuitBreaker()
onnx_scorer = OnnxSuccessScorer()
predictive_radar = PredictiveFailureRadar()
policy_store = PolicyStore()
vault_proxy = VaultTokenProxy()
connector_hub = PaymentConnectorHub(vault_proxy)
copilot_agent = MerchantCopilotAgent()

router_engine = AdaptiveBanditRouter(
    state_store,
    circuit_breaker,
    onnx_scorer,
    predictive_radar=predictive_radar,
    policy_store=policy_store,
)
cascade_engine = AutonomousCascadeEngine(
    router_engine=router_engine,
    circuit_breaker=circuit_breaker,
    predictive_radar=predictive_radar,
    state_store=state_store,
    vault_proxy=vault_proxy,
    connector_hub=connector_hub,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await state_store.connect(list(router_engine.mdr_rates.keys()))
    asyncio.create_task(sync_pending_orders_worker(state_store))
    yield
    await state_store.close()


app = FastAPI(
    title="Rautiq — Autonomous AI Payment Router",
    version="2.2.0",
    lifespan=lifespan,
)

# Register Zero-PAN middleware before CORS so 400 PCI responses still include CORS headers
app.add_middleware(ZeroPanPCIMiddleware)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def _build_metrics_snapshot() -> Dict[str, object]:
    summary = {}
    for gw in router_engine.mdr_rates:
        cached = state_store.get_cached_stats(gw)
        total = cached["total_txns"]
        succ = cached["success_txns"]
        summary[gw] = {
            "mdr_rate": router_engine.mdr_rates[gw],
            "total_txns": int(total),
            "lifetime_sr": round(succ / total, 4) if total else 1.0,
            "cold_start_mode": total < router_engine.cold_start_min_txns,
            "circuit": circuit_breaker.get_health_summary(gw),
            "predictive_radar": predictive_radar.get_gateway_summary(gw),
            "chaos": circuit_breaker.chaos_rules.get(gw, {"failure_rate": 0.0, "extra_latency_ms": 0.0}),
        }
    return {
        "active_policy": router_engine.policy_mode,
        "active_merchant_rules": len(policy_store.rules),
        "connectors": connector_hub.live_connectors_status(),
        "gateways": summary,
    }


@app.get("/")
async def root() -> Dict[str, object]:
    return {
        "service": "Rautiq — Autonomous AI Payment Router",
        "version": "2.2.0",
        "status": "live",
        "pci_boundary": "zero_pan_enforced",
        "predictive_radar": "active",
        "self_healing_cascade": "active",
        "copilot_control_plane": "active",
        "active_policy": router_engine.policy_mode,
        "connectors": connector_hub.live_connectors_status(),
        "compatible_with": ["Hyperswitch", "Stripe", "Razorpay", "Custom Orchestrators"],
        "health": "/health",
        "docs": "/docs",
    }


@app.get("/health")
async def health_check() -> Dict[str, object]:
    return {
        "status": "ok",
        "service": "rautiq-router",
        "version": "2.2.0",
        "redis_mode": "upstash_lua" if state_store.redis_client else "local_ram",
        "onnx_loaded": str(onnx_scorer.session is not None),
        "pci_guardrail": "active",
        "predictive_radar": "active",
        "self_healing_cascade": "active",
        "active_policy": router_engine.policy_mode,
        "active_merchant_rules": len(policy_store.rules),
        "connectors": connector_hub.live_connectors_status(),
    }


_route_idem_locks: Dict[str, asyncio.Lock] = {}
_route_idem_local: Dict[str, tuple[float, str]] = {}
_ROUTE_IDEM_TTL_SEC = 300.0


async def _redis_exec(fn, *args, **kwargs):
    res = fn(*args, **kwargs)
    if inspect.isawaitable(res):
        return await res
    return res


@app.post("/v1/route", response_model=RouteResponse)
async def route_payment(
    ctx: PaymentContext,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> RouteResponse:
    idem_key = (idempotency_key or ctx.transaction_id or "").strip()
    if not idem_key:
        return await _compute_route_decision(ctx)

    now = time.monotonic()
    local_hit = _route_idem_local.get(idem_key)
    if local_hit and local_hit[0] > now:
        return RouteResponse.model_validate_json(local_hit[1])

    lock = _route_idem_locks.setdefault(idem_key, asyncio.Lock())
    redis_key = f"rautiq:route:idem:{idem_key}"
    try:
        async with lock:
            now = time.monotonic()
            local_hit = _route_idem_local.get(idem_key)
            if local_hit and local_hit[0] > now:
                return RouteResponse.model_validate_json(local_hit[1])

            r_client = getattr(state_store, "redis_client", None)
            if r_client is not None:
                try:
                    cached_raw = await _redis_exec(r_client.get, redis_key)
                    if cached_raw:
                        if isinstance(cached_raw, bytes):
                            cached_raw = cached_raw.decode("utf-8")
                        _route_idem_local[idem_key] = (now + _ROUTE_IDEM_TTL_SEC, cached_raw)
                        return RouteResponse.model_validate_json(cached_raw)
                except Exception:
                    pass

            resp = await _compute_route_decision(ctx)
            payload_json = resp.model_dump_json()

            if r_client is not None:
                try:
                    was_set = await _redis_exec(
                        r_client.set, redis_key, payload_json, nx=True, ex=int(_ROUTE_IDEM_TTL_SEC)
                    )
                    if not was_set:
                        winner_raw = await _redis_exec(r_client.get, redis_key)
                        if winner_raw:
                            if isinstance(winner_raw, bytes):
                                winner_raw = winner_raw.decode("utf-8")
                            payload_json = winner_raw
                            resp = RouteResponse.model_validate_json(winner_raw)
                except Exception:
                    pass

            if len(_route_idem_local) >= 2000:
                expired = [k for k, (exp, _) in _route_idem_local.items() if exp <= now]
                for k in expired:
                    _route_idem_local.pop(k, None)
                if len(_route_idem_local) >= 2000:
                    _route_idem_local.pop(next(iter(_route_idem_local)), None)

            _route_idem_local[idem_key] = (now + _ROUTE_IDEM_TTL_SEC, payload_json)
            return resp
    finally:
        if not lock.locked():
            _route_idem_locks.pop(idem_key, None)


async def _compute_route_decision(ctx: PaymentContext) -> RouteResponse:
    t0 = time.perf_counter()
    selected, fallbacks, strategy, pred_sr, risk_score, reason = router_engine.select_gateway(ctx)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    return RouteResponse(
        transaction_id=ctx.transaction_id,
        selected_gateway=selected,
        fallback_gateways=fallbacks,
        routing_strategy=strategy,
        predicted_sr=round(pred_sr, 4),
        mdr_rate=router_engine.mdr_rates[selected],
        pre_failure_risk=round(risk_score, 4),
        decision_reason=reason,
        decision_latency_ms=round(elapsed_ms, 3),
    )


@app.post("/v1/execute_with_healing", response_model=ExecuteHealingResponse)
async def execute_with_healing(
    req: ExecuteHealingRequest,
    bg: BackgroundTasks,
) -> ExecuteHealingResponse:
    return await cascade_engine.execute_with_healing(req, bg=bg)


@app.post("/v1/feedback")
async def record_feedback(payload: FeedbackRequest, bg: BackgroundTasks) -> Dict[str, str | float]:
    reward = router_engine.update_online(
        payload.context,
        payload.gateway,
        payload.is_success,
        payload.gateway_latency_ms,
    )
    predictive_radar.record_outcome(
        payload.gateway,
        payload.context.payment_method,
        payload.context.issuer_bank,
        payload.gateway_latency_ms,
        payload.is_success,
        payload.error_code,
    )
    circuit_breaker.record_outcome(
        payload.gateway,
        payload.is_success,
        payload.gateway_latency_ms,
        payload.error_code,
    )

    bg.add_task(
        state_store.atomic_update_gateway,
        payload.gateway,
        reward,
        payload.is_success,
        payload.gateway_latency_ms,
    )
    bg.add_task(
        state_store.log_to_postgres,
        payload.transaction_id,
        payload.gateway,
        payload.context.payment_method,
        payload.context.issuer_bank,
        payload.context.amount,
        payload.is_success,
        payload.gateway_latency_ms,
        payload.error_code,
        reward,
    )
    return {"status": "accepted", "computed_reward": round(reward, 4)}


# --- Control Plane: LLM Merchant Co-Pilot & Policy Guardrails ---

@app.post("/v1/copilot/diagnose", response_model=CopilotDiagnoseResponse)
async def copilot_diagnose() -> CopilotDiagnoseResponse:
    return await copilot_agent.diagnose(_build_metrics_snapshot())


@app.post("/v1/copilot/compile-policy", response_model=MerchantPolicyRule)
async def copilot_compile_policy(req: PolicyCompileRequest) -> MerchantPolicyRule:
    return await copilot_agent.compile_policy(req.instruction, list(router_engine.mdr_rates.keys()))


@app.post("/v1/copilot/policies/approve", response_model=MerchantPolicyRule)
async def approve_merchant_policy(rule: MerchantPolicyRule) -> MerchantPolicyRule:
    return policy_store.add_rule(rule)


@app.get("/v1/copilot/policies", response_model=List[MerchantPolicyRule])
async def list_merchant_policies() -> List[MerchantPolicyRule]:
    return policy_store.rules


@app.delete("/v1/copilot/policies")
async def clear_merchant_policies() -> Dict[str, str]:
    policy_store.clear_rules()
    return {"status": "all_merchant_policies_cleared"}


@app.post("/v1/policy/mode")
async def update_policy_mode(req: PolicyModeRequest) -> Dict[str, str]:
    router_engine.set_policy_mode(req.policy_mode)
    return {"status": "updated", "active_policy": router_engine.policy_mode}


@app.post("/v1/radar/maintenance")
async def set_maintenance_window(req: MaintenanceWindowRequest) -> Dict[str, object]:
    predictive_radar.set_maintenance_window(
        req.issuer_bank,
        req.start_hour,
        req.end_hour,
        req.force_active,
    )
    return {
        "status": "maintenance_window_active",
        "issuer_bank": req.issuer_bank.upper(),
        "window_hours": [req.start_hour, req.end_hour],
        "force_active": req.force_active,
    }


@app.post("/v1/gateways/register")
async def register_gateway(req: NewGatewayRequest) -> Dict[str, str | float]:
    router_engine.register_new_gateway(req.gateway_name, req.mdr_rate)
    return {
        "status": "registered_cold_start",
        "gateway": req.gateway_name.lower(),
        "exploration_cap": "5% until 50 txns",
    }


@app.post("/v1/chaos/inject")
async def inject_chaos(req: ChaosConfigRequest) -> Dict[str, object]:
    circuit_breaker.chaos_rules[req.gateway] = {
        "failure_rate": req.failure_rate,
        "extra_latency_ms": req.extra_latency_ms,
    }
    return {
        "status": "chaos_active",
        "gateway": req.gateway,
        "rules": circuit_breaker.chaos_rules[req.gateway],
    }


@app.post("/v1/chaos/reset")
async def reset_chaos() -> Dict[str, str]:
    circuit_breaker.chaos_rules.clear()
    predictive_radar.reset_signals()
    return {"status": "all_gateways_recovered"}


@app.get("/v1/metrics")
async def get_metrics() -> Dict[str, object]:
    return _build_metrics_snapshot()
class LivePayRequest(BaseModel):
    amount_inr: float
    idempotency_key: str
    bin_prefix: str = "411111"
    mcc: str = "5411"


@app.post("/v1/live-pay")
async def live_pay(req: LivePayRequest):
    order_id = f"ord_{uuid.uuid4().hex[:10]}"
    return await execute_live_payment(
        store=state_store,  # Yahan bhi wahi naam rakhein jo .connect( se pehle mila
        order_id=order_id,
        idempotency_key=req.idempotency_key,
        amount_inr=req.amount_inr,
        bin_prefix=req.bin_prefix,
        mcc=req.mcc,
    )
@app.post("/v1/audit/csv", tags=["D2C Leak Audit"])
async def audit_payment_csv(file: UploadFile = File(...)):
    if not (file.filename or "").lower().endswith(".csv"):
        raise HTTPException(
            status_code=400,
            detail="Please upload a valid .csv file (PDF/other formats are not supported).",
        )
    content = await file.read()
    try:
        return analyze_payment_csv(content)
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Could not parse CSV file: {exc}",
        )
    
SDK_DIR = Path(__file__).resolve().parents[2] / "sdk"


@app.get("/v1/sdk/public-config", tags=["Fail-Open SDK"])
async def sdk_public_config():
    # Sirf public Key ID return hoti hai; Key Secret kabhi frontend par nahi jata
    return {
        "razorpay_key_id": os.getenv("RAZORPAY_KEY_ID", ""),
        "mode": "sandbox",
    }


@app.get("/sdk/rautiq.js", tags=["Fail-Open SDK"])
async def serve_rautiq_sdk():
    return FileResponse(SDK_DIR / "rautiq.js", media_type="application/javascript")


@app.get("/demo-checkout", tags=["Fail-Open SDK"])
async def serve_demo_checkout():
    return FileResponse(SDK_DIR / "demo-checkout.html", media_type="text/html")

# =============================================================================
# Step 4C: Smart Payment Recovery (Soft-Decline Auto-Failover + 1-Click Links)
# =============================================================================
from fastapi import Request
from fastapi.responses import HTMLResponse
from backend.app.recovery_engine import (
    create_recovery_link_session,
    get_recovery_session,
    recover_live_payment,
)


class RecoverPayRequest(BaseModel):
    order_id: str
    failed_gateway: str
    amount_inr: float
    bin_prefix: str = "411111"
    mcc: str = "5411"
    error_code: str = ""
    error_reason: str = ""
    error_source: str = ""
    error_description: str = ""
    attempt_number: int = 1


class RecoveryLinkRequest(BaseModel):
    order_id: str
    amount_inr: float
    bin_prefix: str = "411111"
    mcc: str = "5411"
    failed_gateways: List[str] = []


@app.post("/v1/recover-pay", tags=["Smart Payment Recovery"])
async def recover_payment_endpoint(req: RecoverPayRequest, request: Request):
    base_url = str(request.base_url).rstrip("/")
    return await recover_live_payment(
        store=state_store,
        order_id=req.order_id,
        failed_gateway=req.failed_gateway,
        amount_inr=req.amount_inr,
        bin_prefix=req.bin_prefix,
        mcc=req.mcc,
        error_code=req.error_code,
        error_reason=req.error_reason,
        error_source=req.error_source,
        error_description=req.error_description,
        attempt_number=req.attempt_number,
        base_url=base_url,
    )


@app.post("/v1/recovery-link", tags=["Smart Payment Recovery"])
async def create_recovery_link_endpoint(req: RecoveryLinkRequest, request: Request):
    base_url = str(request.base_url).rstrip("/")
    return create_recovery_link_session(
        order_id=req.order_id,
        amount_inr=req.amount_inr,
        bin_prefix=req.bin_prefix,
        mcc=req.mcc,
        failed_gateways=req.failed_gateways,
        base_url=base_url,
    )


@app.post("/v1/recover-token/{token}/pay", tags=["Smart Payment Recovery"])
async def execute_recovery_token_payment(token: str):
    sess = get_recovery_session(token)
    if not sess:
        raise HTTPException(status_code=404, detail="Recovery link invalid or expired.")
    new_order_id = f"{sess['order_id']}_lnk_{uuid.uuid4().hex[:4]}"
    idem_key = f"lnk_{token}_{uuid.uuid4().hex[:6]}"
    return await execute_live_payment(
        store=state_store,
        order_id=new_order_id,
        idempotency_key=idem_key,
        amount_inr=float(sess["amount_inr"]),
        bin_prefix=sess["bin_prefix"],
        mcc=sess["mcc"],
        preferred_gateways=sess["preferred_gateways"],
    )


@app.get("/recover/{token}", response_class=HTMLResponse, tags=["Smart Payment Recovery"])
async def serve_recovery_page(token: str):
    sess = get_recovery_session(token)
    if not sess:
        return HTMLResponse(
            "<h2>Recovery link expired or invalid.</h2><p>Please return to checkout.</p>",
            status_code=404,
        )
    html = f"""<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Rautiq Smart Recovery ? Order {sess['order_id']}</title>
  <script src="https://checkout.razorpay.com/v1/checkout.js"></script>
  <script src="https://sdk.cashfree.com/js/v3/cashfree.js"></script>
  <style>
    body {{ font-family: system-ui, sans-serif; background:#0b1020; color:#f8fafc; display:flex; align-items:center; justify-content:center; min-height:100vh; margin:0; }}
    .card {{ background:#111936; border:1px solid #24325c; border-radius:14px; padding:28px; max-width:420px; width:90%; box-shadow:0 16px 40px rgba(0,0,0,.35); }}
    h2 {{ margin:0 0 8px; font-size:20px; }}
    p {{ color:#94a3b8; font-size:14px; line-height:1.5; }}
    .amt {{ font-size:28px; font-weight:700; margin:16px 0; color:#38bdf8; }}
    button {{ width:100%; background:#2563eb; color:#fff; border:none; border-radius:10px; padding:14px; font-size:15px; font-weight:600; cursor:pointer; }}
    button:hover {{ background:#1d4ed8; }}
    #status {{ margin-top:14px; font-size:13px; color:#cbd5e1; }}
  </style>
</head>
<body>
  <div class="card">
    <h2>Complete Your Payment</h2>
    <p>Order <strong>{sess['order_id']}</strong> was paused due to a temporary gateway issue. Rautiq has pre-selected a healthy backup route.</p>
    <div class="amt">INR {float(sess['amount_inr']):.2f}</div>
    <button id="payBtn" onclick="startRecovery()">Pay Now via Backup Route</button>
    <div id="status">Ready</div>
  </div>
  <script>
    async function startRecovery() {{
      const st = document.getElementById('status');
      st.textContent = 'Routing via healthiest backup gateway...';
      const cfg = await (await fetch('/v1/sdk/public-config')).json();
      const res = await fetch('/v1/recover-token/{token}/pay', {{ method: 'POST' }});
      const data = await res.json();
      if (data.status !== 'PROCESSING') {{
        st.textContent = 'Could not start recovery: ' + JSON.stringify(data);
        return;
      }}
      st.textContent = 'Routed to ' + data.gateway.toUpperCase() + ' ? opening checkout...';
      if (data.gateway === 'razorpay') {{
        const rzp = new Razorpay({{
          key: cfg.razorpay_key_id,
          amount: Math.round({float(sess['amount_inr'])} * 100),
          currency: 'INR',
          name: 'Rautiq Smart Recovery',
          order_id: data.gateway_order_id,
          handler: () => {{ st.textContent = 'Payment recovered and completed successfully!'; }}
        }});
        rzp.open();
      }} else if (data.gateway === 'cashfree') {{
        const cf = Cashfree({{ mode: cfg.mode || 'sandbox' }});
        const out = await cf.checkout({{ paymentSessionId: data.payment_session_id, redirectTarget: '_modal' }});
        st.textContent = out?.error ? ('Error: ' + out.error.message) : 'Payment recovered and completed successfully!';
      }}
    }}
  </script>
</body>
</html>"""
    return HTMLResponse(html)


# --- Option 1: Signed Webhooks, Live Reconciliation & Cross-Attempt Double-Capture Guard ---
from .webhooks import (
    get_cashfree_webhook_secret,
    get_razorpay_webhook_secret,
    normalize_cashfree_event,
    normalize_razorpay_event,
    process_verified_webhook,
    verify_cashfree_signature,
    verify_razorpay_signature,
)


@app.post("/v1/webhooks/razorpay", tags=["Signed Webhooks & Reconciliation"])
async def razorpay_webhook_endpoint(request: Request, bg: BackgroundTasks):
    raw_body = await request.body()
    signature = request.headers.get("X-Razorpay-Signature") or request.headers.get("x-razorpay-signature")
    ok, reason = verify_razorpay_signature(raw_body, signature, get_razorpay_webhook_secret())
    if not ok:
        raise HTTPException(status_code=401, detail=reason)

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON webhook body")

    normalized = normalize_razorpay_event(
        payload,
        raw_body,
        event_id_header=request.headers.get("X-Razorpay-Event-Id") or request.headers.get("x-razorpay-event-id"),
    )
    return await process_verified_webhook(
        normalized=normalized,
        state_store=state_store,
        router_engine=router_engine,
        predictive_radar=predictive_radar,
        circuit_breaker=circuit_breaker,
        payment_context_cls=PaymentContext,
        background_tasks=bg,
    )


@app.post("/v1/webhooks/cashfree", tags=["Signed Webhooks & Reconciliation"])
async def cashfree_webhook_endpoint(request: Request, bg: BackgroundTasks):
    raw_body = await request.body()
    ts = request.headers.get("x-webhook-timestamp")
    sig = request.headers.get("x-webhook-signature")
    ok, reason = verify_cashfree_signature(raw_body, ts, sig, get_cashfree_webhook_secret())
    if not ok:
        raise HTTPException(status_code=401, detail=reason)

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON webhook body")

    normalized = normalize_cashfree_event(
        payload,
        raw_body,
        timestamp=ts or "",
        idem_header=request.headers.get("x-idempotency-key"),
    )
    return await process_verified_webhook(
        normalized=normalized,
        state_store=state_store,
        router_engine=router_engine,
        predictive_radar=predictive_radar,
        circuit_breaker=circuit_breaker,
        payment_context_cls=PaymentContext,
        background_tasks=bg,
    )


@app.get("/v1/reconciliation/status", tags=["Signed Webhooks & Reconciliation"])
async def reconciliation_status_endpoint(limit: int = 20):
    return await state_store.get_reconciliation_summary(limit=min(max(limit, 1), 100))


# --- Option 3: Dynamic Merchant Rule Engine (Hot-Reload) ---
from .rule_engine import DynamicRuleUpsertRequest, HotReloadRuleEngine

rule_engine = HotReloadRuleEngine(policy_store)


@app.get("/v1/rules", tags=["Dynamic Merchant Rule Engine"])
async def list_dynamic_rules():
    return {
        "rule_version": rule_engine.version,
        "last_reloaded_at": rule_engine.last_reloaded_at,
        "rules": rule_engine.list_rules(),
    }


@app.post("/v1/rules", tags=["Dynamic Merchant Rule Engine"])
async def upsert_dynamic_rule(req: DynamicRuleUpsertRequest):
    r_client = getattr(state_store, "redis_client", None)
    created = await rule_engine.upsert_rule(req, MerchantPolicyRule, redis_client=r_client)
    return {
        "status": "hot_reloaded",
        "rule_version": rule_engine.version,
        "rule": created,
    }


@app.post("/v1/rules/reload", tags=["Dynamic Merchant Rule Engine"])
async def reload_dynamic_rules():
    r_client = getattr(state_store, "redis_client", None)
    return await rule_engine.reload_from_redis(MerchantPolicyRule, redis_client=r_client)


@app.delete("/v1/rules/{rule_id}", tags=["Dynamic Merchant Rule Engine"])
async def delete_dynamic_rule(rule_id: str):
    r_client = getattr(state_store, "redis_client", None)
    removed = await rule_engine.delete_rule(rule_id, redis_client=r_client)
    if not removed:
        raise HTTPException(status_code=404, detail=f"Rule '{rule_id}' not found")
    return {
        "status": "deleted_and_reloaded",
        "rule_id": rule_id,
        "rule_version": rule_engine.version,
    }


# --- Option 4: Automated Settlement Reconciliation & MDR Fee-Leak Detector ---
from .settlement_audit import reconcile_settlement_csv, run_live_settlement_audit


@app.get("/v1/audit/settlement-live", tags=["Settlement & Fee-Leak Detector"])
async def settlement_live_audit_endpoint(stale_minutes: int = 30):
    return await run_live_settlement_audit(
        state_store=state_store,
        stale_minutes=stale_minutes,
        persist=True,
    )


@app.post("/v1/audit/settlement-csv", tags=["Settlement & Fee-Leak Detector"])
async def settlement_csv_audit_endpoint(
    file: UploadFile = File(...),
    gateway: str | None = None,
):
    raw = await file.read()
    if not raw:
        raise HTTPException(status_code=400, detail="Empty settlement CSV uploaded")
    return await reconcile_settlement_csv(
        csv_bytes=raw,
        state_store=state_store,
        gateway_filter=gateway,
        persist=True,
    )


@app.get("/v1/audit/history", tags=["Settlement & Fee-Leak Detector"])
async def settlement_audit_history_endpoint(limit: int = 20):
    return await state_store.get_settlement_audit_history(limit=limit)
