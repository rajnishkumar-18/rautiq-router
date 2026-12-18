// Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
pub mod decline_router;
pub mod metrics;
pub mod orchestrator;
pub mod proof_verifier;
pub mod shadow_mode;
pub mod state_machine;

use axum::{
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Json},
    routing::{get, post},
    Router,
};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, RwLock},
    time::Instant,
};

#[derive(Clone, Debug, Serialize)]
struct GatewayProfile {
    mdr_rate: f64,
    prior_sr: f64,
    pre_failure_risk: f64,
    circuit_open: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct DynamicRulesState {
    #[serde(default)]
    version: u64,
    #[serde(default)]
    blocked_gateways: Vec<String>,
    #[serde(default)]
    preferred_gateways: Vec<String>,
}

struct AppState {
    gateways: RwLock<HashMap<String, GatewayProfile>>,
    rules: RwLock<DynamicRulesState>,
    ledger: state_machine::PaymentLedger, // Sharded concurrent DashMap (no global RwLock)
    ai_registry: RwLock<proof_verifier::LiveRuleRegistry>,
    metrics: metrics::RouterMetrics, // Lock-free AtomicU64 counters
}

#[derive(Deserialize)]
struct PaymentContext {
    transaction_id: String,
    amount: f64,
    #[serde(default = "default_currency")]
    currency: String,
    #[serde(default = "default_method")]
    payment_method: String,
    #[serde(default = "default_bank")]
    issuer_bank: String,
    #[serde(default)]
    card_bin: Option<String>,
    #[serde(default)]
    is_ai_agent: bool,
    #[serde(default)]
    is_cross_border: bool,
    #[serde(default = "default_true")]
    allow_stablecoin: bool,
    #[serde(default = "default_fx_bps")]
    fx_spread_bps: f64,
    #[serde(default)]
    allowed_gateways: Option<Vec<String>>,
    #[serde(default)]
    blocked_gateways: Vec<String>,
    #[serde(default)]
    preferred_gateways: Vec<String>,
}

#[derive(Deserialize)]
struct SyncGatewayState {
    gateway: String,
    prior_sr: Option<f64>,
    pre_failure_risk: Option<f64>,
    circuit_open: Option<bool>,
    mdr_rate: Option<f64>,
}

fn default_currency() -> String {
    "INR".to_string()
}
fn default_method() -> String {
    "UPI".to_string()
}
fn default_bank() -> String {
    "UNKNOWN".to_string()
}
fn default_true() -> bool {
    true
}
fn default_fx_bps() -> f64 {
    220.0
}

#[derive(Serialize)]
struct RouteResponse {
    transaction_id: String,
    selected_gateway: String,
    fallback_gateways: Vec<String>,
    routing_strategy: String,
    predicted_sr: f64,
    mdr_rate: f64,
    effective_mdr_rate: f64,
    estimated_fee_inr: f64,
    estimated_savings_inr: f64,
    pre_failure_risk: f64,
    decision_reason: String,
    decision_latency_ms: f64,
    engine: &'static str,
}

fn method_mdr_multiplier(method: &str) -> f64 {
    match method.trim().to_ascii_uppercase().as_str() {
        "UPI" => 0.10,   // UPI / zero-MDR rail discount
        "RUPAY" => 0.45, // RuPay domestic lower MDR
        "NETBANKING" | "NB" => 0.90,
        "CARD" | "CREDIT_CARD" | "DEBIT_CARD" => 1.00,
        _ => 0.85,
    }
}

fn effective_mdr_for_context(base_mdr: f64, method: &str) -> f64 {
    (base_mdr * method_mdr_multiplier(method)).clamp(0.0, 0.08)
}

fn ticket_cost_weight(amount: f64) -> f64 {
    // Higher ticket size magnifies cost sensitivity while keeping success rate dominant
    if amount >= 25000.0 {
        4.5
    } else if amount >= 5000.0 {
        3.5
    } else {
        2.2
    }
}

fn round4(v: f64) -> f64 {
    (v * 10000.0).round() / 10000.0
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn passes_luhn(digits: &str) -> bool {
    let mut total = 0u32;
    for (idx, ch) in digits.chars().rev().enumerate() {
        let Some(mut n) = ch.to_digit(10) else {
            return false;
        };
        if idx % 2 == 1 {
            n *= 2;
            if n > 9 {
                n -= 9;
            }
        }
        total += n;
    }
    total % 10 == 0
}

fn detect_pci_violation(val: &Value) -> Option<String> {
    const FORBIDDEN: [&str; 7] = [
        "pan",
        "card_number",
        "card_no",
        "raw_card",
        "cvv",
        "cvc",
        "security_code",
    ];
    match val {
        Value::Object(map) => {
            for (k, v) in map {
                if FORBIDDEN.contains(&k.to_lowercase().trim()) {
                    return Some(format!("Forbidden PCI field detected: '{}'", k));
                }
                if let Some(msg) = detect_pci_violation(v) {
                    return Some(msg);
                }
            }
            None
        }
        Value::Array(arr) => arr.iter().find_map(detect_pci_violation),
        Value::String(s) => {
            let cleaned: String = s.chars().filter(|c| c.is_ascii_digit()).collect();
            if (13..=19).contains(&cleaned.len()) && passes_luhn(&cleaned) {
                Some("Raw card number (PAN) detected in payload".to_string())
            } else {
                None
            }
        }
        _ => None,
    }
}

async fn health() -> Json<Value> {
    Json(json!({
        "status": "ok",
        "service": "rautiq-rust-hotpath",
        "version": "2.8.0",
        "pci_guardrail": "zero_pan_enforced",
        "cost_aware_routing": "enabled",
        "proof_carrying_ai_hot_reload": "enabled",
        "sharded_ledger": "dashmap_enabled",
        "unified_orchestrator": "/v1/orchestrate/execute",
        "prometheus_metrics": "/metrics",
        "target_p99_ms": 1.0
    }))
}

async fn prometheus_metrics(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics.render_prometheus(),
    )
}

async fn get_gateway_state(State(state): State<Arc<AppState>>) -> Json<Value> {
    let gws = state.gateways.read().unwrap();
    Json(json!({ "gateways": *gws }))
}

async fn sync_gateway_state(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<SyncGatewayState>,
) -> impl IntoResponse {
    let mut gws = state.gateways.write().unwrap();
    let entry = gws
        .entry(payload.gateway.clone())
        .or_insert(GatewayProfile {
            mdr_rate: 0.02,
            prior_sr: 0.94,
            pre_failure_risk: 0.0,
            circuit_open: false,
        });

    if let Some(sr) = payload.prior_sr {
        entry.prior_sr = sr.clamp(0.0, 1.0);
    }
    if let Some(risk) = payload.pre_failure_risk {
        entry.pre_failure_risk = risk.clamp(0.0, 1.0);
    }
    if let Some(open) = payload.circuit_open {
        entry.circuit_open = open;
    }
    if let Some(mdr) = payload.mdr_rate {
        entry.mdr_rate = mdr.clamp(0.0, 0.10);
    }

    (
        StatusCode::OK,
        Json(json!({
            "status": "synced",
            "gateway": payload.gateway,
            "prior_sr": entry.prior_sr,
            "pre_failure_risk": entry.pre_failure_risk,
            "circuit_open": entry.circuit_open,
            "mdr_rate": entry.mdr_rate
        })),
    )
}

async fn sync_rules(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<DynamicRulesState>,
) -> impl IntoResponse {
    let mut rules = state.rules.write().unwrap();
    rules.version = payload.version;
    rules.blocked_gateways = payload
        .blocked_gateways
        .into_iter()
        .map(|g| g.to_ascii_lowercase())
        .collect();
    rules.preferred_gateways = payload
        .preferred_gateways
        .into_iter()
        .map(|g| g.to_ascii_lowercase())
        .collect();
    (
        StatusCode::OK,
        Json(json!({
            "status": "rules_synced",
            "version": rules.version,
            "blocked_gateways": rules.blocked_gateways,
            "preferred_gateways": rules.preferred_gateways
        })),
    )
}

async fn route_payment(
    State(state): State<Arc<AppState>>,
    Json(raw_payload): Json<Value>,
) -> impl IntoResponse {
    let t0 = Instant::now();

    // 1. Sub-microsecond Zero-PAN PCI-DSS Guardrail
    if let Some(violation) = detect_pci_violation(&raw_payload) {
        state.metrics.inc_pci_blocked();
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "PCI_DSS_VIOLATION",
                "detail": format!("{}. Rautiq Rust hot path enforces Zero-PAN.", violation)
            })),
        );
    }

    let ctx: PaymentContext = match serde_json::from_value(raw_payload) {
        Ok(c) => c,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "error": "INVALID_CONTEXT", "detail": err.to_string() })),
            );
        }
    };

    let has_allowed = ctx
        .allowed_gateways
        .as_ref()
        .map(|v| !v.is_empty())
        .unwrap_or(false);

    // 2. Next-Gen AI Microtransaction & Hybrid USDC Cross-Border Check
    if !has_allowed {
        let is_micro = ctx.is_ai_agent
            || (ctx.currency.eq_ignore_ascii_case("INR") && ctx.amount <= 50.0)
            || (!ctx.currency.eq_ignore_ascii_case("INR") && ctx.amount <= 1.0);

        if is_micro {
            let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let eff_mdr = 0.0015;
            let fee_inr = round2(ctx.amount.max(0.0) * eff_mdr);
            let savings_inr = round2((ctx.amount.max(0.0) * 0.02 - fee_inr).max(0.0));
            state.metrics.record_route(savings_inr);
            let resp = RouteResponse {
                transaction_id: ctx.transaction_id,
                selected_gateway: "ai_micro_rail".to_string(),
                fallback_gateways: vec!["hdfc_direct".to_string(), "cashfree".to_string()],
                routing_strategy: "AI_MICROTRANSACTION_BATCH_RAIL".to_string(),
                predicted_sr: 0.996,
                mdr_rate: eff_mdr,
                effective_mdr_rate: eff_mdr,
                estimated_fee_inr: fee_inr,
                estimated_savings_inr: savings_inr,
                pre_failure_risk: 0.0,
                decision_reason:
                    "Rust hot path routed AI agent microtransaction to 0.15% metered rail."
                        .to_string(),
                decision_latency_ms: (elapsed_ms * 1000.0).round() / 1000.0,
                engine: "rust-axum-hotpath",
            };
            return (StatusCode::OK, Json(serde_json::to_value(resp).unwrap()));
        }

        let is_intl = ctx.is_cross_border || !ctx.currency.eq_ignore_ascii_case("INR");
        if is_intl && ctx.allow_stablecoin {
            let fiat_all_in = 0.029 + (ctx.fx_spread_bps / 10000.0);
            if 0.0040 < fiat_all_in {
                let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
                let eff_mdr = 0.0040;
                let fee_inr = round2(ctx.amount.max(0.0) * eff_mdr);
                let savings_inr = round2((ctx.amount.max(0.0) * fiat_all_in - fee_inr).max(0.0));
                state.metrics.record_route(savings_inr);
                let resp = RouteResponse {
                    transaction_id: ctx.transaction_id,
                    selected_gateway: "usdc_rail".to_string(),
                    fallback_gateways: vec!["razorpay".to_string()],
                    routing_strategy: "USDC_STABLECOIN_CROSS_BORDER".to_string(),
                    predicted_sr: 0.992,
                    mdr_rate: eff_mdr,
                    effective_mdr_rate: eff_mdr,
                    estimated_fee_inr: fee_inr,
                    estimated_savings_inr: savings_inr,
                    pre_failure_risk: 0.0,
                    decision_reason: format!(
                        "Rust hot path bypassed {:.2}% Fiat+FX for 0.40% T+0 USDC rail.",
                        fiat_all_in * 100.0
                    ),
                    decision_latency_ms: (elapsed_ms * 1000.0).round() / 1000.0,
                    engine: "rust-axum-hotpath",
                };
                return (StatusCode::OK, Json(serde_json::to_value(resp).unwrap()));
            }
        }
    }

    // 3. Multi-Objective Cost-Aware + Thompson-Perturbed Utility + Verified AI Rule Boost
    let gws = state.gateways.read().unwrap();
    let rules_snap = state.rules.read().unwrap().clone();
    let ai_preferred = state.ai_registry.read().unwrap().preferred_gateways.clone();

    let active_blocked: Vec<String> = if !ctx.blocked_gateways.is_empty() {
        ctx.blocked_gateways
            .iter()
            .map(|s| s.to_ascii_lowercase())
            .collect()
    } else {
        rules_snap.blocked_gateways.clone()
    };

    let mut active_preferred: Vec<String> = if !ctx.preferred_gateways.is_empty() {
        ctx.preferred_gateways
            .iter()
            .map(|s| s.to_ascii_lowercase())
            .collect()
    } else {
        rules_snap.preferred_gateways.clone()
    };

    for gw in ai_preferred {
        if !active_preferred.iter().any(|p| p.eq_ignore_ascii_case(&gw)) {
            active_preferred.push(gw);
        }
    }

    let mut rng = rand::thread_rng();
    let c_weight = ticket_cost_weight(ctx.amount);

    let mut scored: Vec<(String, f64, f64, &GatewayProfile)> = gws
        .iter()
        .filter(|(name, _)| match &ctx.allowed_gateways {
            Some(allowed) if !allowed.is_empty() => {
                allowed.iter().any(|a| a.eq_ignore_ascii_case(name))
            }
            _ => true,
        })
        .filter(|(_, p)| !p.circuit_open)
        .filter(|(_, p)| !(ctx.amount >= 5000.0 && p.pre_failure_risk >= 0.50))
        .map(|(name, prof)| {
            let bank_affinity =
                if ctx.issuer_bank.eq_ignore_ascii_case("HDFC") && name == "hdfc_direct" {
                    0.06
                } else {
                    0.0
                };
            let bin_bonus =
                if ctx.card_bin.is_some() && ctx.payment_method.eq_ignore_ascii_case("CARD") {
                    0.01
                } else {
                    0.0
                };
            let eff_mdr = effective_mdr_for_context(prof.mdr_rate, &ctx.payment_method);
            let ts_jitter: f64 = rng.gen_range(-0.008..0.008);
            let rule_boost = if active_preferred.iter().any(|p| p.eq_ignore_ascii_case(name)) {
                0.25
            } else {
                0.0
            };
            let rule_penalty = if active_blocked.iter().any(|b| b.eq_ignore_ascii_case(name)) {
                1.50
            } else {
                0.0
            };
            let utility = (prof.prior_sr + bank_affinity + bin_bonus + rule_boost + ts_jitter)
                - (c_weight * eff_mdr)
                - (0.90 * prof.pre_failure_risk)
                - rule_penalty;
            (name.clone(), utility, eff_mdr, prof)
        })
        .collect();

    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

    let max_eff_mdr = scored
        .iter()
        .map(|(_, _, mdr, _)| *mdr)
        .fold(0.0_f64, f64::max);

    let (chosen, _, chosen_eff_mdr, chosen_prof) = scored.first().cloned().unwrap_or_else(|| {
        let fallback_prof = gws.get("razorpay").unwrap();
        let eff = effective_mdr_for_context(fallback_prof.mdr_rate, &ctx.payment_method);
        ("razorpay".to_string(), 0.0, eff, fallback_prof)
    });

    let fallbacks: Vec<String> = scored
        .iter()
        .skip(1)
        .map(|(name, _, _, _)| name.clone())
        .collect();

    let amt = ctx.amount.max(0.0);
    let fee_inr = round2(amt * chosen_eff_mdr);
    let max_fee_inr = round2(amt * max_eff_mdr.max(chosen_eff_mdr));
    let savings_inr = round2((max_fee_inr - fee_inr).max(0.0));
    state.metrics.record_route(savings_inr);

    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let resp = RouteResponse {
        transaction_id: ctx.transaction_id,
        selected_gateway: chosen.clone(),
        fallback_gateways: fallbacks,
        routing_strategy: if ctx.amount >= 5000.0 {
            "COST_AWARE_HIGH_VALUE_GMV_SHIELD".to_string()
        } else {
            "COST_AWARE_THOMPSON_SAMPLING".to_string()
        },
        predicted_sr: round4(chosen_prof.prior_sr),
        mdr_rate: round4(chosen_prof.mdr_rate),
        effective_mdr_rate: round4(chosen_eff_mdr),
        estimated_fee_inr: fee_inr,
        estimated_savings_inr: savings_inr,
        pre_failure_risk: round4(chosen_prof.pre_failure_risk),
        decision_reason: format!(
            "Rust cost-aware router picked {} (eff MDR {:.2}%, est fee INR {:.2}, saved INR {:.2}, risk {:.2}) in {:.3}ms.",
            chosen,
            chosen_eff_mdr * 100.0,
            fee_inr,
            savings_inr,
            chosen_prof.pre_failure_risk,
            elapsed_ms
        ),
        decision_latency_ms: (elapsed_ms * 1000.0).round() / 1000.0,
        engine: "rust-axum-hotpath",
    };

    (StatusCode::OK, Json(serde_json::to_value(resp).unwrap()))
}

/// Unified atomic orchestration:
/// Zero-PAN -> Cost-Aware Router (+ Verified AI Rules) -> Shadow Evaluator -> Smart Decline / AI Failover -> Sharded FSM -> Metrics
async fn orchestrate_execute(
    State(state): State<Arc<AppState>>,
    Json(raw_payload): Json<Value>,
) -> impl IntoResponse {
    let t0 = Instant::now();

    // 1. Zero-PAN PCI-DSS Guardrail
    if let Some(violation) = detect_pci_violation(&raw_payload) {
        state.metrics.inc_pci_blocked();
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "PCI_DSS_VIOLATION",
                "detail": format!("{}. GuardRoute enforces Zero-PAN.", violation)
            })),
        );
    }

    let req: orchestrator::OrchestrateRequest = match serde_json::from_value(raw_payload) {
        Ok(r) => r,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "error": "INVALID_ORCHESTRATION_REQUEST", "detail": err.to_string() })),
            );
        }
    };

    let clean_key = req.idempotency_key.trim().to_string();
    if clean_key.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "status": "Rejected",
                "error": state_machine::StateTransitionError::MissingIdempotencyKey
            })),
        );
    }

    // 2. Score gateways + resolve failover in-memory (short read locks, zero blocking I/O)
    let (
        primary_gateway,
        primary_prof,
        primary_eff_mdr,
        savings_inr,
        baseline_name,
        baseline_prof,
        baseline_eff_mdr,
        failover_decision,
    ) = {
        let gws = state.gateways.read().unwrap();
        let rules_snap = state.rules.read().unwrap().clone();
        let ai_reg = state.ai_registry.read().unwrap();

        let active_blocked: Vec<String> = if !req.blocked_gateways.is_empty() {
            req.blocked_gateways
                .iter()
                .map(|s| s.to_ascii_lowercase())
                .collect()
        } else {
            rules_snap.blocked_gateways.clone()
        };

        let mut active_preferred: Vec<String> = if !req.preferred_gateways.is_empty() {
            req.preferred_gateways
                .iter()
                .map(|s| s.to_ascii_lowercase())
                .collect()
        } else {
            rules_snap.preferred_gateways.clone()
        };

        for gw in &ai_reg.preferred_gateways {
            if !active_preferred.iter().any(|p| p.eq_ignore_ascii_case(gw)) {
                active_preferred.push(gw.clone());
            }
        }

        let mut rng = rand::thread_rng();
        let c_weight = ticket_cost_weight(req.amount);

        let mut scored: Vec<(String, f64, f64, GatewayProfile)> = gws
            .iter()
            .filter(|(name, _)| match &req.allowed_gateways {
                Some(allowed) if !allowed.is_empty() => {
                    allowed.iter().any(|a| a.eq_ignore_ascii_case(name))
                }
                _ => true,
            })
            .filter(|(_, p)| !p.circuit_open)
            .filter(|(_, p)| !(req.amount >= 5000.0 && p.pre_failure_risk >= 0.50))
            .map(|(name, prof)| {
                let bank_affinity =
                    if req.issuer_bank.eq_ignore_ascii_case("HDFC") && name == "hdfc_direct" {
                        0.06
                    } else {
                        0.0
                    };
                let bin_bonus =
                    if req.card_bin.is_some() && req.payment_method.eq_ignore_ascii_case("CARD") {
                        0.01
                    } else {
                        0.0
                    };
                let eff_mdr = effective_mdr_for_context(prof.mdr_rate, &req.payment_method);
                let ts_jitter: f64 = rng.gen_range(-0.008..0.008);
                let rule_boost = if active_preferred.iter().any(|p| p.eq_ignore_ascii_case(name)) {
                    0.25
                } else {
                    0.0
                };
                let rule_penalty = if active_blocked.iter().any(|b| b.eq_ignore_ascii_case(name)) {
                    1.50
                } else {
                    0.0
                };
                let utility = (prof.prior_sr + bank_affinity + bin_bonus + rule_boost + ts_jitter)
                    - (c_weight * eff_mdr)
                    - (0.90 * prof.pre_failure_risk)
                    - rule_penalty;
                (name.clone(), utility, eff_mdr, prof.clone())
            })
            .collect();

        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

        let max_eff_mdr = scored
            .iter()
            .map(|(_, _, mdr, _)| *mdr)
            .fold(0.0_f64, f64::max);

        let (chosen, _, chosen_eff_mdr, chosen_prof) = scored.first().cloned().unwrap_or_else(|| {
            let fallback_prof = gws.get("razorpay").cloned().unwrap_or(GatewayProfile {
                mdr_rate: 0.02,
                prior_sr: 0.945,
                pre_failure_risk: 0.0,
                circuit_open: false,
            });
            let eff = effective_mdr_for_context(fallback_prof.mdr_rate, &req.payment_method);
            ("razorpay".to_string(), 0.0, eff, fallback_prof)
        });

        let fallback_gw = scored.get(1).map(|(name, _, _, _)| name.clone());

        let amt = req.amount.max(0.0);
        let fee_inr = round2(amt * chosen_eff_mdr);
        let max_fee_inr = round2(amt * max_eff_mdr.max(chosen_eff_mdr));
        let est_savings = round2((max_fee_inr - fee_inr).max(0.0));

        let base_key = req.shadow_baseline_gateway.trim().to_ascii_lowercase();
        let base_prof = gws
            .get(&base_key)
            .or_else(|| gws.get("razorpay"))
            .cloned()
            .unwrap_or(GatewayProfile {
                mdr_rate: 0.02,
                prior_sr: 0.945,
                pre_failure_risk: 0.0,
                circuit_open: false,
            });
        let base_eff_mdr = effective_mdr_for_context(base_prof.mdr_rate, &req.payment_method);

        let decision = orchestrator::resolve_failover(
            req.simulated_decline_code.as_deref(),
            &chosen,
            fallback_gw.as_deref(),
            &ai_reg,
        );

        (
            chosen,
            chosen_prof,
            chosen_eff_mdr,
            est_savings,
            base_key,
            base_prof,
            base_eff_mdr,
            decision,
        )
    };

    // 3. Parallel Shadow Mode Evaluation (zero blast radius savings & SR guardrail check)
    let shadow_req = shadow_mode::ShadowRequest {
        transaction_id: req.transaction_id.clone(),
        amount: req.amount,
        baseline_gateway: baseline_name,
        baseline_mdr: baseline_eff_mdr,
        baseline_sr: baseline_prof.prior_sr,
        candidate_gateway: primary_gateway.clone(),
        candidate_mdr: primary_eff_mdr,
        candidate_sr: primary_prof.prior_sr,
        candidate_risk_score: primary_prof.pre_failure_risk,
        candidate_circuit_open: primary_prof.circuit_open,
    };
    let shadow_report = shadow_mode::ShadowEvaluator::evaluate(&shadow_req);
    state
        .metrics
        .record_shadow_eval(shadow_report.promotion_safe);

    // 4. Deterministic Sharded State Machine Execution (DashMap)
    let (executed_gateway, ledger_record, idempotent_replay) = match &failover_decision {
        orchestrator::FailoverDecision::TerminalBlock { reason, .. } => {
            let fail_key = format!("{}:fail", clean_key);
            match state.ledger.apply_transition(
                &req.transaction_id,
                req.amount,
                &fail_key,
                state_machine::PaymentEvent::Fail {
                    reason: reason.clone(),
                },
            ) {
                Ok(state_machine::TransitionOutcome::Transitioned { record }) => {
                    (primary_gateway.clone(), record, false)
                }
                Ok(state_machine::TransitionOutcome::IdempotentReplay { record }) => {
                    state.metrics.inc_idempotent_replay();
                    (primary_gateway.clone(), record, true)
                }
                Err(err) => {
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({ "status": "Rejected", "error": err })),
                    );
                }
            }
        }
        other => {
            let target_gw = match other {
                orchestrator::FailoverDecision::VerifiedAiSwitch { target_gateway, .. }
                | orchestrator::FailoverDecision::VerifiedAiRetry { target_gateway, .. }
                | orchestrator::FailoverDecision::DeterministicSoftFailover {
                    target_gateway, ..
                } => target_gateway.clone(),
                _ => primary_gateway.clone(),
            };

            let auth_key = format!("{}:auth", clean_key);
            let cap_key = format!("{}:cap", clean_key);

            let auth_res = state.ledger.apply_transition(
                &req.transaction_id,
                req.amount,
                &auth_key,
                state_machine::PaymentEvent::Authorize {
                    gateway: target_gw.clone(),
                },
            );

            let auth_replayed = match auth_res {
                Ok(state_machine::TransitionOutcome::Transitioned { .. }) => false,
                Ok(state_machine::TransitionOutcome::IdempotentReplay { .. }) => true,
                Err(err) => {
                    if matches!(
                        err,
                        state_machine::StateTransitionError::DoubleCaptureBlocked { .. }
                    ) {
                        state.metrics.inc_double_capture_blocked();
                    }
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({ "status": "Rejected", "error": err })),
                    );
                }
            };

            let cap_res = state.ledger.apply_transition(
                &req.transaction_id,
                req.amount,
                &cap_key,
                state_machine::PaymentEvent::Capture {
                    gateway: target_gw.clone(),
                },
            );

            match cap_res {
                Ok(state_machine::TransitionOutcome::Transitioned { record }) => {
                    state.metrics.record_route(savings_inr);
                    (target_gw, record, false)
                }
                Ok(state_machine::TransitionOutcome::IdempotentReplay { record }) => {
                    state.metrics.inc_idempotent_replay();
                    (target_gw, record, auth_replayed)
                }
                Err(err) => {
                    if matches!(
                        err,
                        state_machine::StateTransitionError::DoubleCaptureBlocked { .. }
                    ) {
                        state.metrics.inc_double_capture_blocked();
                    }
                    return (
                        StatusCode::CONFLICT,
                        Json(json!({ "status": "Rejected", "error": err })),
                    );
                }
            }
        }
    };

    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let final_state = format!("{:?}", ledger_record.current_state);

    let resp = orchestrator::OrchestrateResponse {
        transaction_id: req.transaction_id,
        final_state,
        idempotent_replay,
        primary_gateway,
        executed_gateway,
        estimated_savings_inr: savings_inr,
        failover_decision,
        shadow_report,
        ledger_record,
        total_orchestration_latency_ms: (elapsed_ms * 1000.0).round() / 1000.0,
        engine: "guardroute-unified-rust-orchestrator",
    };

    (StatusCode::OK, Json(serde_json::to_value(resp).unwrap()))
}

#[derive(Deserialize)]
struct TransitionRequest {
    transaction_id: String,
    amount: f64,
    idempotency_key: String,
    event: state_machine::PaymentEvent,
}

#[derive(Deserialize)]
struct PaymentStatusQuery {
    transaction_id: String,
}

async fn transition_payment(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<TransitionRequest>,
) -> impl IntoResponse {
    match state.ledger.apply_transition(
        &payload.transaction_id,
        payload.amount,
        &payload.idempotency_key,
        payload.event,
    ) {
        Ok(outcome) => {
            if matches!(
                outcome,
                state_machine::TransitionOutcome::IdempotentReplay { .. }
            ) {
                state.metrics.inc_idempotent_replay();
            }
            (StatusCode::OK, Json(json!(outcome)))
        }
        Err(err) => {
            if matches!(
                err,
                state_machine::StateTransitionError::DoubleCaptureBlocked { .. }
            ) {
                state.metrics.inc_double_capture_blocked();
            }
            let status = match err {
                state_machine::StateTransitionError::MissingIdempotencyKey => {
                    StatusCode::BAD_REQUEST
                }
                _ => StatusCode::CONFLICT,
            };
            (
                status,
                Json(json!({
                    "status": "Rejected",
                    "error": err
                })),
            )
        }
    }
}

async fn get_payment_status(
    State(state): State<Arc<AppState>>,
    Query(params): Query<PaymentStatusQuery>,
) -> impl IntoResponse {
    match state.ledger.get(&params.transaction_id) {
        Some(record) => (StatusCode::OK, Json(json!(record))),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": "PAYMENT_NOT_FOUND",
                "transaction_id": params.transaction_id
            })),
        ),
    }
}

async fn evaluate_shadow(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<shadow_mode::ShadowRequest>,
) -> Json<shadow_mode::ShadowReport> {
    let report = shadow_mode::ShadowEvaluator::evaluate(&payload);
    state.metrics.record_shadow_eval(report.promotion_safe);
    Json(report)
}

#[derive(Deserialize)]
struct RollbackRequest {
    decline_code: String,
}

/// Verifies an untrusted AI rule and hot-reloads it into live routing ONLY if formally proven safe
async fn apply_ai_rule(
    State(state): State<Arc<AppState>>,
    Json(proposal): Json<proof_verifier::AiRuleProposal>,
) -> impl IntoResponse {
    let rule_id = proposal.rule_id.clone();
    let verifier = proof_verifier::ProofCarryingVerifier::default_strict();

    match verifier.verify(proposal) {
        Ok(verified) => {
            let mut registry = state.ai_registry.write().unwrap();
            let receipt = registry.hot_reload(verified);
            let active_preferred = registry.preferred_gateways.clone();
            state.metrics.inc_ai_hot_reloaded();
            (
                StatusCode::OK,
                Json(json!({
                    "status": "HotReloaded",
                    "receipt": receipt,
                    "active_preferred_gateways": active_preferred
                })),
            )
        }
        Err(violations) => {
            state.metrics.inc_ai_rejected();
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({
                    "status": "Rejected",
                    "rule_id": rule_id,
                    "detail": "Untrusted AI proposal blocked before touching live routing table",
                    "violations": violations
                })),
            )
        }
    }
}

async fn get_active_ai_rules(State(state): State<Arc<AppState>>) -> Json<Value> {
    let registry = state.ai_registry.read().unwrap();
    Json(json!({
        "version": registry.version,
        "preferred_gateways": registry.preferred_gateways,
        "active_rules_by_code": registry.active_rules_by_code
    }))
}

async fn rollback_ai_rule(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<RollbackRequest>,
) -> impl IntoResponse {
    let mut registry = state.ai_registry.write().unwrap();
    if registry.rollback(&payload.decline_code) {
        state.metrics.inc_ai_rolled_back();
        (
            StatusCode::OK,
            Json(json!({
                "status": "RolledBack",
                "decline_code": payload.decline_code,
                "new_version": registry.version,
                "active_preferred_gateways": registry.preferred_gateways
            })),
        )
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({
                "status": "NotFound",
                "decline_code": payload.decline_code
            })),
        )
    }
}

#[tokio::main]
async fn main() {
    let mut initial = HashMap::new();
    initial.insert(
        "hdfc_direct".to_string(),
        GatewayProfile {
            mdr_rate: 0.0120,
            prior_sr: 0.96,
            pre_failure_risk: 0.0,
            circuit_open: false,
        },
    );
    initial.insert(
        "cashfree".to_string(),
        GatewayProfile {
            mdr_rate: 0.0175,
            prior_sr: 0.93,
            pre_failure_risk: 0.0,
            circuit_open: false,
        },
    );
    initial.insert(
        "payu".to_string(),
        GatewayProfile {
            mdr_rate: 0.0185,
            prior_sr: 0.935,
            pre_failure_risk: 0.0,
            circuit_open: false,
        },
    );
    initial.insert(
        "razorpay".to_string(),
        GatewayProfile {
            mdr_rate: 0.0200,
            prior_sr: 0.945,
            pre_failure_risk: 0.0,
            circuit_open: false,
        },
    );

    let state = Arc::new(AppState {
        gateways: RwLock::new(initial),
        rules: RwLock::new(DynamicRulesState::default()),
        ledger: state_machine::PaymentLedger::new(),
        ai_registry: RwLock::new(proof_verifier::LiveRuleRegistry::new()),
        metrics: metrics::RouterMetrics::new(),
    });

    let app = Router::new()
        .route("/v1/orchestrate/execute", post(orchestrate_execute))
        .route("/v1/decline/decide", post(decline_router::handle_decline))
        .route("/v1/ai/verify-rule", post(proof_verifier::handle_verify_rule))
        .route("/v1/ai/apply-rule", post(apply_ai_rule))
        .route("/v1/ai/active-rules", get(get_active_ai_rules))
        .route("/v1/ai/rollback-rule", post(rollback_ai_rule))
        .route("/v1/payments/transition", post(transition_payment))
        .route("/v1/payments/status", get(get_payment_status))
        .route("/v1/shadow/evaluate", post(evaluate_shadow))
        .route("/metrics", get(prometheus_metrics))
        .route("/health", get(health))
        .route("/v1/state", get(get_gateway_state))
        .route("/v1/sync-state", post(sync_gateway_state))
        .route("/v1/sync-rules", post(sync_rules))
        .route("/v1/route", post(route_payment))
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    println!("Rautiq Rust Hot-Path Sidecar listening on http://{}", addr);
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}