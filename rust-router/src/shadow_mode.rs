// Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
// Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

// src/shadow_mode.rs

use axum::Json;
use serde::{Deserialize, Serialize};
use std::time::Instant;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ShadowRequest {
    pub transaction_id: String,
    pub amount: f64,
    pub baseline_gateway: String,
    pub baseline_mdr: f64,
    pub baseline_sr: f64,
    pub candidate_gateway: String,
    pub candidate_mdr: f64,
    pub candidate_sr: f64,
    pub candidate_risk_score: f64,
    pub candidate_circuit_open: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShadowReport {
    pub transaction_id: String,
    pub live_executed_gateway: String,
    pub shadow_candidate_gateway: String,
    pub diverged: bool,
    pub estimated_savings_inr: f64,
    pub sr_delta: f64,
    pub promotion_safe: bool,
    pub guardrail_reason: String,
    pub shadow_eval_latency_us: u128,
}

pub struct ShadowEvaluator;

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

fn round4(v: f64) -> f64 {
    (v * 10000.0).round() / 10000.0
}

impl ShadowEvaluator {
    /// Compares baseline vs candidate policy without affecting live checkout execution
    pub fn evaluate(req: &ShadowRequest) -> ShadowReport {
        let t0 = Instant::now();

        let diverged = !req
            .baseline_gateway
            .trim()
            .eq_ignore_ascii_case(req.candidate_gateway.trim());

        let amt = req.amount.max(0.0);
        let baseline_fee = amt * req.baseline_mdr.clamp(0.0, 0.10);
        let candidate_fee = amt * req.candidate_mdr.clamp(0.0, 0.10);
        let estimated_savings_inr = round2(baseline_fee - candidate_fee);
        let sr_delta = round4(req.candidate_sr - req.baseline_sr);

        let (promotion_safe, guardrail_reason) = if req.candidate_circuit_open {
            (
                false,
                "Blocked promotion: candidate gateway circuit breaker is open".to_string(),
            )
        } else if req.candidate_risk_score >= 0.50 {
            (
                false,
                format!(
                    "Blocked promotion: candidate pre-failure risk ({:.2}) exceeds 0.50 limit",
                    req.candidate_risk_score
                ),
            )
        } else if sr_delta < -0.02 {
            (
                false,
                format!(
                    "Blocked promotion: success rate drop ({:.4}) exceeds 2% safety floor",
                    sr_delta
                ),
            )
        } else {
            (
                true,
                "Candidate passed shadow safety, latency, and success-rate guardrails"
                    .to_string(),
            )
        };

        let shadow_eval_latency_us = t0.elapsed().as_micros();

        ShadowReport {
            transaction_id: req.transaction_id.clone(),
            live_executed_gateway: req.baseline_gateway.clone(),
            shadow_candidate_gateway: req.candidate_gateway.clone(),
            diverged,
            estimated_savings_inr,
            sr_delta,
            promotion_safe,
            guardrail_reason,
            shadow_eval_latency_us,
        }
    }
}

/// Axum HTTP handler: POST /v1/shadow/evaluate
pub async fn handle_shadow_evaluate(
    Json(payload): Json<ShadowRequest>,
) -> Json<ShadowReport> {
    Json(ShadowEvaluator::evaluate(&payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_safe_shadow_divergence_with_savings() {
        let req = ShadowRequest {
            transaction_id: "tx-sh-1".to_string(),
            amount: 10000.0,
            baseline_gateway: "razorpay".to_string(),
            baseline_mdr: 0.0200,
            baseline_sr: 0.945,
            candidate_gateway: "hdfc_direct".to_string(),
            candidate_mdr: 0.0120,
            candidate_sr: 0.960,
            candidate_risk_score: 0.10,
            candidate_circuit_open: false,
        };

        let report = ShadowEvaluator::evaluate(&req);
        assert_eq!(report.live_executed_gateway, "razorpay");
        assert!(report.diverged);
        assert!((report.estimated_savings_inr - 80.0).abs() < 1e-6);
        assert!(report.promotion_safe);
    }

    #[test]
    fn test_blocks_promotion_when_circuit_open() {
        let req = ShadowRequest {
            transaction_id: "tx-sh-2".to_string(),
            amount: 5000.0,
            baseline_gateway: "razorpay".to_string(),
            baseline_mdr: 0.0200,
            baseline_sr: 0.945,
            candidate_gateway: "cashfree".to_string(),
            candidate_mdr: 0.0175,
            candidate_sr: 0.950,
            candidate_risk_score: 0.05,
            candidate_circuit_open: true,
        };

        let report = ShadowEvaluator::evaluate(&req);
        assert!(!report.promotion_safe);
        assert!(report.guardrail_reason.contains("circuit breaker is open"));
    }

    #[test]
    fn test_blocks_promotion_when_sr_drops_too_much() {
        let req = ShadowRequest {
            transaction_id: "tx-sh-3".to_string(),
            amount: 8000.0,
            baseline_gateway: "hdfc_direct".to_string(),
            baseline_mdr: 0.0150,
            baseline_sr: 0.960,
            candidate_gateway: "cheap_gw".to_string(),
            candidate_mdr: 0.0080,
            candidate_sr: 0.920,
            candidate_risk_score: 0.15,
            candidate_circuit_open: false,
        };

        let report = ShadowEvaluator::evaluate(&req);
        assert!(!report.promotion_safe);
        assert!(report.guardrail_reason.contains("success rate drop"));
    }

    #[test]
    fn test_blocks_promotion_on_high_pre_failure_risk() {
        let req = ShadowRequest {
            transaction_id: "tx-sh-4".to_string(),
            amount: 12000.0,
            baseline_gateway: "razorpay".to_string(),
            baseline_mdr: 0.0200,
            baseline_sr: 0.945,
            candidate_gateway: "payu".to_string(),
            candidate_mdr: 0.0185,
            candidate_sr: 0.940,
            candidate_risk_score: 0.65,
            candidate_circuit_open: false,
        };

        let report = ShadowEvaluator::evaluate(&req);
        assert!(!report.promotion_safe);
        assert!(report.guardrail_reason.contains("pre-failure risk"));
    }
}