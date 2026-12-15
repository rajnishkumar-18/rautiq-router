# Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
import os
import random
import time
import uuid

import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st

st.set_page_config(page_title="Rautiq — Autonomous AI Payment Router", layout="wide")


def get_api_url() -> str:
    try:
        if "API_URL" in st.secrets:
            return str(st.secrets["API_URL"]).rstrip("/")
    except Exception:
        pass
    return os.getenv("API_URL", "https://hyperswitch-ai-router.onrender.com").rstrip("/")


API_URL = get_api_url()

if "history" not in st.session_state:
    st.session_state.history = []
if "saved_gmv" not in st.session_state:
    st.session_state.saved_gmv = 0.0
if "saved_mdr" not in st.session_state:
    st.session_state.saved_mdr = 0.0
if "healed_count" not in st.session_state:
    st.session_state.healed_count = 0
if "streaming" not in st.session_state:
    st.session_state.streaming = False
if "compiled_rule_draft" not in st.session_state:
    st.session_state.compiled_rule_draft = None
if "diagnosis_report" not in st.session_state:
    st.session_state.diagnosis_report = None

BASE_SR = {"razorpay": 0.94, "payu": 0.93, "cashfree": 0.92, "hdfc_direct": 0.96}
MDR_MAP = {"razorpay": 0.0200, "payu": 0.0185, "cashfree": 0.0175, "hdfc_direct": 0.0120}


def simulate_gateway_exec(gw: str, chaos_rules: dict):
    rule = chaos_rules.get(gw, {"failure_rate": 0.0, "extra_latency_ms": 0.0})
    base_sr = BASE_SR.get(gw, 0.93)
    effective_sr = max(0.05, base_sr * (1.0 - rule["failure_rate"]))
    is_ok = random.random() < effective_sr
    lat = random.uniform(120, 240) + rule["extra_latency_ms"]
    err = None if is_ok else ("GATEWAY_TIMEOUT" if lat > 2500 else random.choice(["U30", "Z9", "ISSUER_DOWN"]))
    return is_ok, lat, err


def send_batch(n: int = 8, use_self_healing: bool = True):
    metrics_resp = requests.get(f"{API_URL}/v1/metrics", timeout=10).json()
    chaos_rules = {g: d["chaos"] for g, d in metrics_resp["gateways"].items()}

    for _ in range(n):
        ctx = {
            "transaction_id": f"txn_{uuid.uuid4().hex[:8]}",
            "amount": round(random.uniform(250, 9500), 2),
            "payment_method": random.choice(["UPI", "UPI", "CARD"]),
            "issuer_bank": random.choice(["HDFC", "SBI", "ICICI", "AXIS"]),
            "card_bin": random.choice(["411111", "520012", "607482", None]),
            "card_network": random.choice(["VISA", "MASTERCARD", "RUPAY"]),
            "hour_of_day": random.choice([14, 20, 21]),
        }

        route_res = requests.post(f"{API_URL}/v1/route", json=ctx, timeout=10).json()
        static_gw = "hdfc_direct" if ctx["issuer_bank"] == "HDFC" else "razorpay"
        static_ok, _, _ = simulate_gateway_exec(static_gw, chaos_rules)

        if use_self_healing:
            heal_res = requests.post(
                f"{API_URL}/v1/execute_with_healing",
                json={"context": ctx, "max_retries": 2, "use_live_sandbox": False},
                timeout=12,
            ).json()
            ai_ok = heal_res["final_status"] == "SUCCESS"
            ai_gw = heal_res["winning_gateway"] or route_res["selected_gateway"]
            healed = heal_res.get("healed_silently", False)
            if healed:
                st.session_state.healed_count += 1
                reason_text = (
                    f"[SILENTLY HEALED in {heal_res['total_attempts']} tries -> {ai_gw}] "
                    + route_res.get("decision_reason", "")
                )
            else:
                reason_text = route_res.get("decision_reason", "")
        else:
            ai_gw = route_res["selected_gateway"]
            ai_ok, ai_lat, ai_err = simulate_gateway_exec(ai_gw, chaos_rules)
            reason_text = route_res.get("decision_reason", "")
            requests.post(
                f"{API_URL}/v1/feedback",
                json={
                    "transaction_id": ctx["transaction_id"],
                    "gateway": ai_gw,
                    "context": ctx,
                    "is_success": ai_ok,
                    "gateway_latency_ms": ai_lat,
                    "error_code": ai_err,
                },
                timeout=10,
            )

        if ai_ok and not static_ok:
            st.session_state.saved_gmv += ctx["amount"]
        if ai_ok and static_ok:
            mdr_diff = (MDR_MAP.get(static_gw, 0.02) - MDR_MAP.get(ai_gw, route_res["mdr_rate"])) * ctx["amount"]
            st.session_state.saved_mdr += mdr_diff

        st.session_state.history.append({
            "tick": len(st.session_state.history) + 1,
            "txn_id": ctx["transaction_id"],
            "amount": ctx["amount"],
            "ai_ok": int(ai_ok),
            "static_ok": int(static_ok),
            "gateway": ai_gw,
            "strategy": route_res["routing_strategy"],
            "risk": route_res.get("pre_failure_risk", 0.0),
            "reason": reason_text,
            "latency_ms": route_res["decision_latency_ms"],
        })
    st.session_state.history = st.session_state.history[-300:]


st.title("Rautiq — Autonomous AI Payment Router")
st.caption(
    f"v2.5.0 | Predictive Radar + Cost Routing + Hot-Reload Rules + Settlement Audit | Zero-PAN PCI Active | Backend: {API_URL}"
)

with st.sidebar:
    st.header("Rautiq Traffic & Policy")
    self_healing_stream = st.toggle("Enable Autonomous Self-Healing Retries", value=True)
    if st.button("Start / Pause Live Traffic", type="primary", use_container_width=True):
        st.session_state.streaming = not st.session_state.streaming
    if st.button("Send 20 Transactions Now", use_container_width=True):
        send_batch(20, use_self_healing=self_healing_stream)

    policy_choice = st.radio(
        "Active Bandit Algorithm",
        ["THOMPSON_SAMPLING", "LINUCB"],
        horizontal=True,
    )
    if st.button("Apply Bandit Policy", use_container_width=True):
        requests.post(f"{API_URL}/v1/policy/mode", json={"policy_mode": policy_choice}, timeout=10)
        st.success(f"Switched to {policy_choice}")

    st.divider()
    st.subheader("Predictive Pre-Failure Tests")
    if st.button("Inject HDFC Latency Creep (+380ms, 0% Fail)", use_container_width=True):
        requests.post(
            f"{API_URL}/v1/chaos/inject",
            json={"gateway": "hdfc_direct", "failure_rate": 0.0, "extra_latency_ms": 380},
        )
    if st.button("Trigger HDFC Maintenance Window", use_container_width=True):
        requests.post(
            f"{API_URL}/v1/radar/maintenance",
            json={"issuer_bank": "HDFC", "start_hour": 2, "end_hour": 3, "force_active": True},
        )

    st.divider()
    st.subheader("Hard Outage Chaos Tests")
    if st.button("Crash HDFC Direct (85% Failure)", use_container_width=True):
        requests.post(
            f"{API_URL}/v1/chaos/inject",
            json={"gateway": "hdfc_direct", "failure_rate": 0.85, "extra_latency_ms": 400},
        )
    if st.button("Crash Razorpay (80% Failure)", use_container_width=True):
        requests.post(
            f"{API_URL}/v1/chaos/inject",
            json={"gateway": "razorpay", "failure_rate": 0.80, "extra_latency_ms": 500},
        )
    if st.button("Add 4s Timeout on PayU", use_container_width=True):
        requests.post(
            f"{API_URL}/v1/chaos/inject",
            json={"gateway": "payu", "failure_rate": 0.20, "extra_latency_ms": 4200},
        )
    if st.button("Recover All Gateways & Clear Radar", use_container_width=True):
        requests.post(f"{API_URL}/v1/chaos/reset")

    st.divider()
    st.subheader("Test Cold-Start Guardrail")
    if st.button("Add New Gateway (paytm_pg @ 1.4% MDR)", use_container_width=True):
        requests.post(
            f"{API_URL}/v1/gateways/register",
            json={"gateway_name": "paytm_pg", "mdr_rate": 0.014},
        )
        BASE_SR["paytm_pg"] = 0.95
        MDR_MAP["paytm_pg"] = 0.014


tab_radar, tab_healing, tab_copilot, tab_rules, tab_webhooks, tab_audit = st.tabs(
    [
        "1. Live Chaos & Predictive Radar",
        "2. Autonomous Self-Healing Lab",
        "3. LLM Merchant Co-Pilot",
        "4. Dynamic Rules (Hot-Reload)",
        "5. Webhooks & Double-Capture Guard",
        "6. Settlement & Fee-Leak Audit",
    ]
)

# ==============================================================================
# TAB 1: LIVE CHAOS & PREDICTIVE RADAR
# ==============================================================================
with tab_radar:
    df = pd.DataFrame(st.session_state.history)
    c1, c2, c3, c4, c5 = st.columns(5)
    ai_sr = df["ai_ok"].tail(40).mean() * 100 if len(df) else 100.0
    st_sr = df["static_ok"].tail(40).mean() * 100 if len(df) else 100.0
    avg_lat = df["latency_ms"].tail(40).mean() if len(df) else 0.0

    c1.metric("Rautiq Rolling SR", f"{ai_sr:.1f}%", f"{ai_sr - st_sr:+.1f}% vs Static")
    c2.metric("Saved GMV", f"Rs {st.session_state.saved_gmv:,.0f}")
    c3.metric("Net MDR Savings", f"Rs {st.session_state.saved_mdr:,.0f}")
    c4.metric("Silently Healed Txns", f"{st.session_state.healed_count}")
    c5.metric("Avg Decision Latency", f"{avg_lat:.2f} ms", "Target: <10 ms")

    if len(df) >= 5:
        df["ai_rolling_sr"] = df["ai_ok"].rolling(20, min_periods=1).mean() * 100
        df["static_rolling_sr"] = df["static_ok"].rolling(20, min_periods=1).mean() * 100

        fig = go.Figure()
        fig.add_trace(
            go.Scatter(
                x=df["tick"],
                y=df["ai_rolling_sr"],
                name="Rautiq Autonomous Router",
                line=dict(color="#00C853", width=3),
            )
        )
        fig.add_trace(
            go.Scatter(
                x=df["tick"],
                y=df["static_rolling_sr"],
                name="Static Rule Router",
                line=dict(color="#FF5252", width=2, dash="dash"),
            )
        )
        fig.update_layout(
            height=340,
            yaxis_title="Success Rate (%)",
            yaxis_range=[30, 102],
            xaxis_title="Transaction Stream",
        )
        st.plotly_chart(fig, use_container_width=True)

    try:
        metrics_payload = requests.get(f"{API_URL}/v1/metrics", timeout=10).json()
        metrics = metrics_payload["gateways"]
        active_pol = metrics_payload.get("active_policy", "THOMPSON_SAMPLING")
        active_rules_cnt = metrics_payload.get("active_merchant_rules", 0)

        rows = []
        for gw, info in metrics.items():
            radar = info.get("predictive_radar", {})
            rows.append({
                "Gateway": gw,
                "Radar Status": radar.get("radar_status", "HEALTHY"),
                "Pre-Failure Risk": f"{radar.get('pre_failure_risk', 0.0):.2f}",
                "EWMA Latency": f"{radar.get('ewma_latency_ms', 200.0):.0f} ms (+{radar.get('latency_creep_ms', 0.0):.0f}ms)",
                "Circuit State": info["circuit"]["state"],
                "30s Window SR": f"{info['circuit']['window_sr_30s'] * 100:.1f}%",
                "Total Txns": info["total_txns"],
                "MDR": f"{info['mdr_rate'] * 100:.2f}%",
            })
        st.subheader(
            f"Live Predictive Radar & Circuit Matrix (Policy: {active_pol} | Active Co-Pilot Rules: {active_rules_cnt})"
        )
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    except Exception as e:
        st.error(f"Backend unreachable: {e}")

    if len(df) > 0:
        st.subheader("Glass-Box Explainable Routing Audit (Latest 6 Decisions)")
        audit_df = df.tail(6)[["txn_id", "amount", "gateway", "strategy", "risk", "reason"]].iloc[::-1]
        audit_df.columns = ["Txn ID", "Amount (Rs)", "Gateway", "Strategy", "Risk", "Audit Reason"]
        st.dataframe(audit_df, use_container_width=True, hide_index=True)


# ==============================================================================
# TAB 2: AUTONOMOUS SELF-HEALING LAB
# ==============================================================================
with tab_healing:
    st.subheader("Zero-PAN Vault Tokenization & Silent Failover Cascade")
    st.write(
        "Test how Rautiq tokenizes card metadata, classifies **Soft vs. Hard Declines**, "
        "rewrites payloads for silent backup-acquirer retries, and suggests smart checkout fallbacks."
    )

    col_a, col_b, col_c, col_d = st.columns(4)
    with col_a:
        test_amount = st.number_input("Order Amount (Rs)", min_value=50.0, max_value=250000.0, value=4500.0, step=250.0)
    with col_b:
        test_method = st.selectbox("Payment Method", ["UPI", "CARD", "NETBANKING"])
    with col_c:
        test_bank = st.selectbox("Issuer Bank", ["HDFC", "SBI", "ICICI", "AXIS"])
    with col_d:
        test_retries = st.slider("Max Silent Retries", min_value=0, max_value=3, value=2)

    use_live_sbx = st.checkbox(
        "Use Live Stripe / Razorpay Test Mode Keys (if configured on backend)", value=False
    )

    if st.button("Execute Payment with Self-Healing Cascade", type="primary"):
        payload = {
            "context": {
                "transaction_id": f"heal_{uuid.uuid4().hex[:8]}",
                "amount": test_amount,
                "currency": "INR",
                "payment_method": test_method,
                "issuer_bank": test_bank,
                "card_bin": "411111" if test_method == "CARD" else None,
                "card_network": "VISA" if test_method == "CARD" else None,
                "hour_of_day": 20,
            },
            "max_retries": test_retries,
            "use_live_sandbox": use_live_sbx,
        }
        try:
            res = requests.post(f"{API_URL}/v1/execute_with_healing", json=payload, timeout=15).json()

            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Final Status", res["final_status"])
            m2.metric("Winning Gateway", res["winning_gateway"] or "None")
            m3.metric("Total Attempts", res["total_attempts"])
            m4.metric("Healed Silently?", "YES" if res["healed_silently"] else "NO")

            if res.get("smart_checkout_fallback"):
                st.warning(
                    f"Smart Checkout Rail Hint: **{res['smart_checkout_fallback']}** "
                    "(Card acquirers exhausted; prompt 1-tap UPI Intent on client)."
                )

            st.markdown("#### Attempt-by-Attempt Execution Trace")
            attempts_df = pd.DataFrame(res["attempts"])
            st.dataframe(attempts_df, use_container_width=True, hide_index=True)
        except Exception as exc:
            st.error(f"Execution failed: {exc}")


# ==============================================================================
# TAB 3: LLM MERCHANT CO-PILOT & POLICY GUARDRAILS
# ==============================================================================
with tab_copilot:
    st.subheader("Rautiq FinOps Co-Pilot (Control-Plane AI)")
    st.write(
        "Diagnose conversion drops in plain English and compile natural-language merchant policies "
        "into sub-0.1ms deterministic routing guardrails."
    )

    left_col, right_col = st.columns(2)

    with left_col:
        st.markdown("### 1. Root-Cause Telemetry Diagnosis")
        if st.button("Diagnose Live Gateway Health", type="primary", use_container_width=True):
            try:
                diag = requests.post(f"{API_URL}/v1/copilot/diagnose", timeout=20).json()
                st.session_state.diagnosis_report = diag
            except Exception as exc:
                st.error(f"Diagnosis error: {exc}")

        if st.session_state.diagnosis_report:
            diag = st.session_state.diagnosis_report
            st.info(f"**Engine:** `{diag['engine']}`\n\n{diag['summary']}")
            st.markdown("**Detected Root Causes:**")
            for rc in diag.get("root_causes", []):
                st.write(f"- {rc}")
            st.markdown("**Co-Pilot Recommended Rules:**")
            for rec in diag.get("recommended_rules", []):
                st.code(rec, language="text")

    with right_col:
        st.markdown("### 2. Natural-Language Policy Compiler")
        instruction_input = st.text_input(
            "Enter a routing rule in plain English:",
            value="Block razorpay for orders above 5000",
        )
        if st.button("Compile Rule to JSON", use_container_width=True):
            try:
                compiled = requests.post(
                    f"{API_URL}/v1/copilot/compile-policy",
                    json={"instruction": instruction_input},
                    timeout=15,
                ).json()
                st.session_state.compiled_rule_draft = compiled
            except Exception as exc:
                st.error(f"Compilation failed: {exc}")

        if st.session_state.compiled_rule_draft:
            st.markdown("**Compiled Deterministic Policy Preview:**")
            st.json(st.session_state.compiled_rule_draft)
            if st.button("1-Click Approve & Deploy Policy to Hot Path", type="primary", use_container_width=True):
                try:
                    requests.post(
                        f"{API_URL}/v1/copilot/policies/approve",
                        json=st.session_state.compiled_rule_draft,
                        timeout=10,
                    )
                    st.success("Policy deployed to Rautiq sub-0.1ms guardrail engine!")
                    st.session_state.compiled_rule_draft = None
                except Exception as exc:
                    st.error(f"Deploy failed: {exc}")

    st.divider()
    st.markdown("### Active Deployed Merchant Policies")
    try:
        active_policies = requests.get(f"{API_URL}/v1/copilot/policies", timeout=10).json()
        if active_policies:
            st.dataframe(pd.DataFrame(active_policies), use_container_width=True, hide_index=True)
            if st.button("Clear All Deployed Policies"):
                requests.delete(f"{API_URL}/v1/copilot/policies", timeout=10)
                st.rerun()
        else:
            st.caption("No custom merchant rules active. Rautiq Bandit + Predictive Radar is in full autonomous control.")
    except Exception as exc:
        st.error(f"Could not fetch active policies: {exc}")



# ==============================================================================
# TAB 4: DYNAMIC MERCHANT RULE ENGINE (HOT-RELOAD + REDIS/RUST SYNC)
# ==============================================================================
with tab_rules:
    st.subheader("Dynamic Merchant Rule Engine (Zero-Downtime Hot-Reload)")
    st.caption("Rules sync live to PolicyStore, Upstash Redis, and the Rust (:8080) hot-path router without restarts.")

    c_form, c_list = st.columns([1, 1.4])
    with c_form:
        st.markdown("#### Create / Upsert Routing Rule")
        with st.form("dynamic_rule_form", clear_on_submit=True):
            r_desc = st.text_input("Rule Description", value="Prefer cashfree on high-ticket card orders")
            r_action = st.selectbox("Action", ["PREFER_GATEWAY", "BLOCK_GATEWAY"])
            r_gw = st.selectbox("Target Gateway", ["cashfree", "razorpay", "payu", "hdfc_direct"])
            c1, c2 = st.columns(2)
            r_min = c1.number_input("Min Amount (INR)", min_value=0.0, value=10000.0, step=500.0)
            r_max = c2.number_input("Max Amount (INR, 0 = none)", min_value=0.0, value=0.0, step=1000.0)
            c3, c4 = st.columns(2)
            r_method = c3.selectbox("Payment Method", ["ANY", "CARD", "UPI", "NETBANKING"])
            r_bin = c4.text_input("Card BIN Prefix (optional)", value="")
            c5, c6 = st.columns(2)
            r_bank = c5.text_input("Issuer Bank (optional)", value="")
            r_prio = c6.number_input("Priority (lower runs first)", min_value=1, max_value=999, value=50)
            submitted = st.form_submit_button("Hot-Reload Rule", type="primary")
            if submitted:
                payload = {
                    "description": r_desc.strip() or "Custom routing rule",
                    "action": r_action,
                    "target_gateway": r_gw,
                    "min_amount": r_min if r_min > 0 else None,
                    "max_amount": r_max if r_max > 0 else None,
                    "payment_method": None if r_method == "ANY" else r_method,
                    "bin_prefix": r_bin.strip() or None,
                    "issuer_bank": r_bank.strip().upper() or None,
                    "priority": int(r_prio),
                    "enabled": True,
                }
                try:
                    resp = requests.post(f"{API_URL}/v1/rules", json=payload, timeout=10)
                    if resp.status_code == 200:
                        st.success(f"Hot-reloaded rule (version {resp.json().get('rule_version')})")
                    else:
                        st.error(f"Rule upsert failed ({resp.status_code}): {resp.text}")
                except Exception as exc:
                    st.error(f"API error: {exc}")

    with c_list:
        hdr1, hdr2 = st.columns([2, 1])
        hdr1.markdown("#### Active Hot-Reload Rules")
        if hdr2.button("Force Redis + Rust Reload"):
            try:
                rel = requests.post(f"{API_URL}/v1/rules/reload", timeout=10).json()
                st.success(f"{rel.get('status')} | v{rel.get('rule_version')} ({rel.get('rules_count')} rules)")
            except Exception as exc:
                st.error(f"Reload failed: {exc}")

        try:
            rules_resp = requests.get(f"{API_URL}/v1/rules", timeout=10).json()
            rules_list = rules_resp.get("rules", [])
            st.caption(f"Rule Snapshot Version: v{rules_resp.get('rule_version', 1)} | Active Rules: {len(rules_list)}")
            if rules_list:
                st.dataframe(pd.DataFrame(rules_list), use_container_width=True, hide_index=True)
                del_id = st.selectbox("Select Rule ID to Delete", [r["rule_id"] for r in rules_list])
                if st.button("Delete Selected Rule"):
                    dres = requests.delete(f"{API_URL}/v1/rules/{del_id}", timeout=10)
                    if dres.status_code == 200:
                        st.success(f"Deleted {del_id} and synced rollback.")
                        st.rerun()
                    else:
                        st.error(dres.text)
            else:
                st.info("No active hot-reload rules. Add one on the left to test instant Rust sidecar sync.")
        except Exception as exc:
            st.error(f"Could not fetch rules: {exc}")


# ==============================================================================
# TAB 5: SIGNED WEBHOOKS & CROSS-ATTEMPT DOUBLE-CAPTURE GUARD
# ==============================================================================
with tab_webhooks:
    st.subheader("Signed Webhooks & Cross-Attempt Double-Capture Guard")
    st.caption("Tracks HMAC-SHA256 verified Razorpay/Cashfree webhooks, idempotent dedupe, and auto-refund alerts.")

    if st.button("Refresh Reconciliation Status"):
        st.rerun()

    try:
        rec = requests.get(f"{API_URL}/v1/reconciliation/status", timeout=10).json()
        alerts = rec.get("duplicate_capture_alerts") or rec.get("alerts") or []
        events = rec.get("recent_webhooks") or rec.get("webhook_events") or []
        total_exposure = sum(float(a.get("amount_inr", 0) or 0) for a in alerts)

        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Storage Engine", str(rec.get("storage", "postgres")).upper())
        k2.metric("Double-Capture Alerts", len(alerts))
        k3.metric("Protected Duplicate GMV", f"INR {total_exposure:,.2f}")
        k4.metric("Verified Webhook Events", len(events))

        st.markdown("#### Cross-Attempt Double-Capture Alerts (Auto-Refund Queue)")
        if alerts:
            st.dataframe(pd.DataFrame(alerts), use_container_width=True, hide_index=True)
        else:
            st.success("Zero active double-capture conflicts detected.")

        if events:
            st.markdown("#### Recent Verified Webhook Events")
            st.dataframe(pd.DataFrame(events), use_container_width=True, hide_index=True)
    except Exception as exc:
        st.error(f"Could not fetch reconciliation status: {exc}")


# ==============================================================================
# TAB 6: AUTOMATED SETTLEMENT RECONCILIATION & MDR FEE-LEAK DETECTOR
# ==============================================================================
with tab_audit:
    st.subheader("Automated Settlement Reconciliation & MDR Fee-Leak Detector")
    st.caption("Cross-checks live PostgreSQL payment ledgers and gateway payout CSVs against contracted MDR + 18% GST.")

    a_col1, a_col2 = st.columns(2)
    with a_col1:
        st.markdown("#### 1. Live PostgreSQL Ledger Audit")
        stale_mins = st.number_input("Stale PROCESSING Threshold (mins)", min_value=5, max_value=240, value=30)
        if st.button("Run Live Ledger Audit", type="primary"):
            try:
                live_rep = requests.get(
                    f"{API_URL}/v1/audit/settlement-live",
                    params={"stale_minutes": int(stale_mins)},
                    timeout=15,
                ).json()
                exp = live_rep.get("financial_exposure_inr", {})
                summ = live_rep.get("summary", {})
                m1, m2, m3 = st.columns(3)
                m1.metric("Captured GMV", f"INR {exp.get('captured_gmv_inr', 0):,.2f}")
                m2.metric("MDR Routing Headroom", f"INR {exp.get('mdr_routing_headroom_inr', 0):,.2f}")
                m3.metric("Actionable Leakage", f"INR {exp.get('total_actionable_leakage_inr', 0):,.2f}")
                st.json({"summary": summ, "financial_exposure_inr": exp})
            except Exception as exc:
                st.error(f"Live audit failed: {exc}")

    with a_col2:
        st.markdown("#### 2. Gateway Settlement Payout CSV Reconciliation")
        csv_file = st.file_uploader("Upload Settlement CSV (order_id, gateway, payment_method, gross_amount, fee_charged, tax, settled_amount, utr)", type=["csv"])
        gw_filter = st.selectbox("Gateway Scope", ["ALL", "razorpay", "cashfree", "payu", "hdfc_direct"])
        if csv_file is not None and st.button("Reconcile Settlement CSV"):
            try:
                params = {} if gw_filter == "ALL" else {"gateway": gw_filter}
                res = requests.post(
                    f"{API_URL}/v1/audit/settlement-csv",
                    params=params,
                    files={"file": (csv_file.name, csv_file.getvalue(), "text/csv")},
                    timeout=20,
                )
                if res.status_code == 200:
                    rep = res.json()
                    lb = rep.get("leakage_breakdown_inr", {})
                    st.warning(rep.get("recommendation", "Audit completed."))
                    c1, c2, c3 = st.columns(3)
                    c1.metric("MDR Overcharge", f"INR {lb.get('mdr_overcharge_inr', 0):,.2f}")
                    c2.metric("Short Settlements", f"INR {lb.get('short_settlement_inr', 0):,.2f}")
                    c3.metric("Missing Payout GMV", f"INR {lb.get('missing_payout_gmv_inr', 0):,.2f}")
                    st.json(rep.get("findings", {}))
                else:
                    st.error(f"CSV reconciliation failed ({res.status_code}): {res.text}")
            except Exception as exc:
                st.error(f"Upload failed: {exc}")

    st.divider()
    st.markdown("#### Persisted Audit Run History")
    try:
        hist = requests.get(f"{API_URL}/v1/audit/history", params={"limit": 10}, timeout=10).json()
        runs = hist.get("runs", [])
        if runs:
            st.dataframe(pd.DataFrame(runs), use_container_width=True, hide_index=True)
        else:
            st.caption("No persisted audit runs yet. Click 'Run Live Ledger Audit' above to create the first run.")
    except Exception as exc:
        st.error(f"Could not load audit history: {exc}")


if st.session_state.streaming:
    send_batch(6, use_self_healing=self_healing_stream)
    time.sleep(0.6)
    st.rerun()