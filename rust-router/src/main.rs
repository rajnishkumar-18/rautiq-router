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

struct AppState {
    gateways: RwLock<HashMap<String, GatewayProfile>>,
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
    pre_failure_risk: f64,
    decision_reason: String,
    decision_latency_ms: f64,
    engine: &'static str,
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
        "version": "2.4.0",
        "pci_guardrail": "zero_pan_enforced",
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
        entry.mdr_rate = mdr;
    }

    (
        StatusCode::OK,
        Json(json!({
            "status": "synced",
            "gateway": payload.gateway,
            "prior_sr": entry.prior_sr,
            "pre_failure_risk": entry.pre_failure_risk,
            "circuit_open": entry.circuit_open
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
            let resp = RouteResponse {
                transaction_id: ctx.transaction_id,
                selected_gateway: "ai_micro_rail".to_string(),
                fallback_gateways: vec!["hdfc_direct".to_string(), "cashfree".to_string()],
                routing_strategy: "AI_MICROTRANSACTION_BATCH_RAIL".to_string(),
                predicted_sr: 0.996,
                mdr_rate: 0.0015,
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
                let resp = RouteResponse {
                    transaction_id: ctx.transaction_id,
                    selected_gateway: "usdc_rail".to_string(),
                    fallback_gateways: vec!["razorpay".to_string()],
                    routing_strategy: "USDC_STABLECOIN_CROSS_BORDER".to_string(),
                    predicted_sr: 0.992,
                    mdr_rate: 0.0040,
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

    // 3. Sub-millisecond Thompson-perturbed Utility + Predictive Risk + High-Value GMV Shield
    let gws = state.gateways.read().unwrap();
    let mut rng = rand::thread_rng();
    let mut scored: Vec<(String, f64, &GatewayProfile)> = gws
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
            let bin_bonus = if ctx.card_bin.is_some() && ctx.payment_method == "CARD" {
                0.01
            } else {
                0.0
            };
            let ts_jitter: f64 = rng.gen_range(-0.025..0.025);
            let utility = (prof.prior_sr + bank_affinity + bin_bonus + ts_jitter)
                - (2.5 * prof.mdr_rate)
                - (0.90 * prof.pre_failure_risk);
            (name.clone(), utility, prof)
        })
        .collect();

    scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

    let (chosen, _, chosen_prof) = scored.first().cloned().unwrap_or_else(|| {
        ctx.allowed_gateways
            .as_ref()
            .and_then(|v| v.first())
            .and_then(|name| gws.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)))
            .map(|(k, p)| (k.clone(), 0.0, p))
            .unwrap_or_else(|| {
                let fallback_prof = gws.get("razorpay").unwrap();
                ("razorpay".to_string(), 0.0, fallback_prof)
            })
    });

    let fallbacks: Vec<String> = scored
        .iter()
        .skip(1)
        .map(|(name, _, _)| name.clone())
        .collect();

    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let resp = RouteResponse {
        transaction_id: ctx.transaction_id,
        selected_gateway: chosen.clone(),
        fallback_gateways: fallbacks,
        routing_strategy: if ctx.amount >= 5000.0 {
            "HIGH_VALUE_GMV_SHIELD".to_string()
        } else {
            "THOMPSON_SAMPLING_OPTIMIZED".to_string()
        },
        predicted_sr: chosen_prof.prior_sr,
        mdr_rate: chosen_prof.mdr_rate,
        pre_failure_risk: chosen_prof.pre_failure_risk,
        decision_reason: format!(
            "Rust hot path selected {} (MDR {:.2}%, risk {:.2}) in {:.3}ms.",
            chosen,
            chosen_prof.mdr_rate * 100.0,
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
    });

    let app = Router::new()
        .route("/health", get(health))
        .route("/v1/state", get(get_gateway_state))
        .route("/v1/sync-state", post(sync_gateway_state))
        .route("/v1/route", post(route_payment))
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    println!("Rautiq Rust Hot-Path Sidecar listening on http://{}", addr);
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}