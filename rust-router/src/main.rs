// Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
use axum::{
    extract::State,
    http::StatusCode,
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
        "UPI" => 0.10,         // UPI / zero-MDR rail discount
        "RUPAY" => 0.45,       // RuPay domestic lower MDR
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
        "version": "2.5.0",
        "pci_guardrail": "zero_pan_enforced",
        "cost_aware_routing": "enabled",
        "target_p99_ms": 1.0
    }))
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

    // 2. Next-Gen AI Microtransaction & Hybrid USDC Cross-Border Check (when not restricted to live fiat gateways)
    if !has_allowed {
        let is_micro = ctx.is_ai_agent
            || (ctx.currency.eq_ignore_ascii_case("INR") && ctx.amount <= 50.0)
            || (!ctx.currency.eq_ignore_ascii_case("INR") && ctx.amount <= 1.0);

        if is_micro {
            let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let eff_mdr = 0.0015;
            let fee_inr = round2(ctx.amount.max(0.0) * eff_mdr);
            let savings_inr = round2((ctx.amount.max(0.0) * 0.02 - fee_inr).max(0.0));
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

    // 3. Multi-Objective Cost-Aware + Thompson-Perturbed Utility + High-Value GMV Shield
    let gws = state.gateways.read().unwrap();
    let rules_snap = state.rules.read().unwrap().clone();
    let active_blocked: Vec<String> = if !ctx.blocked_gateways.is_empty() {
        ctx.blocked_gateways.iter().map(|s| s.to_ascii_lowercase()).collect()
    } else {
        rules_snap.blocked_gateways.clone()
    };
    let active_preferred: Vec<String> = if !ctx.preferred_gateways.is_empty() {
        ctx.preferred_gateways.iter().map(|s| s.to_ascii_lowercase()).collect()
    } else {
        rules_snap.preferred_gateways.clone()
    };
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
            let bin_bonus = if ctx.card_bin.is_some() && ctx.payment_method.eq_ignore_ascii_case("CARD") {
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

    // Compute highest-cost eligible gateway for exact INR savings vs most expensive eligible rail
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
            "Rust cost-aware router picked {} (eff MDR {:.2}%, est fee ?{:.2}, saved ?{:.2}, risk {:.2}) in {:.3}ms.",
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
    });

    let app = Router::new()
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
