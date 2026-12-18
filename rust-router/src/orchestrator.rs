// Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
// Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

// src/orchestrator.rs

use crate::decline_router::{DeclineCategory, DeclineRouter};
use crate::proof_verifier::{LiveRuleRegistry, ProposedAction};
use crate::shadow_mode::ShadowReport;
use crate::state_machine::PaymentRecord;
use serde::{Deserialize, Serialize};

fn default_currency() -> String {
    "INR".to_string()
}

fn default_method() -> String {
    "UPI".to_string()
}

fn default_bank() -> String {
    "UNKNOWN".to_string()
}

fn default_baseline_gateway() -> String {
    "razorpay".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrchestrateRequest {
    pub transaction_id: String,
    pub amount: f64,
    pub idempotency_key: String,
    #[serde(default = "default_currency")]
    pub currency: String,
    #[serde(default = "default_method")]
    pub payment_method: String,
    #[serde(default = "default_bank")]
    pub issuer_bank: String,
    #[serde(default)]
    pub card_bin: Option<String>,
    #[serde(default)]
    pub allowed_gateways: Option<Vec<String>>,
    #[serde(default)]
    pub blocked_gateways: Vec<String>,
    #[serde(default)]
    pub preferred_gateways: Vec<String>,
    /// Optional simulated gateway decline code (e.g. "91", "54", "43") to test failover & guardrails
    #[serde(default)]
    pub simulated_decline_code: Option<String>,
    /// Baseline gateway used for parallel shadow-mode savings & SR comparison
    #[serde(default = "default_baseline_gateway")]
    pub shadow_baseline_gateway: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "action")]
pub enum FailoverDecision {
    NoneRequired,
    VerifiedAiSwitch {
        rule_id: String,
        target_gateway: String,
        recommended_delay_ms: u64,
    },
    VerifiedAiRetry {
        rule_id: String,
        target_gateway: String,
        recommended_delay_ms: u64,
    },
    DeterministicSoftFailover {
        target_gateway: String,
        recommended_delay_ms: u64,
    },
    TerminalBlock {
        category: String,
        reason: String,
        fraud_alert: bool,
    },
}

#[derive(Debug, Clone, Serialize)]
pub struct OrchestrateResponse {
    pub transaction_id: String,
    pub final_state: String,
    pub idempotent_replay: bool,
    pub primary_gateway: String,
    pub executed_gateway: String,
    pub estimated_savings_inr: f64,
    pub failover_decision: FailoverDecision,
    pub shadow_report: ShadowReport,
    pub ledger_record: PaymentRecord,
    pub total_orchestration_latency_ms: f64,
    pub engine: &'static str,
}

/// Resolves failover deterministically: checks formally verified AI hot-reloaded rules first,
/// then falls back to the O(1) ISO 8583 decline classifier.
pub fn resolve_failover(
    decline_code: Option<&str>,
    primary_gateway: &str,
    fallback_gateway: Option<&str>,
    ai_registry: &LiveRuleRegistry,
) -> FailoverDecision {
    let Some(raw_code) = decline_code else {
        return FailoverDecision::NoneRequired;
    };

    let code = raw_code.trim();
    if code.is_empty() {
        return FailoverDecision::NoneRequired;
    }

    // 1. Check if a formally verified AI rule is hot-reloaded for this decline code
    if let Some(verified) = ai_registry.get_active_rule(code) {
        let rule = verified.rule();
        return match &rule.proposed_action {
            ProposedAction::SwitchGateway {
                fallback_gateway,
                delay_ms,
            } => FailoverDecision::VerifiedAiSwitch {
                rule_id: rule.rule_id.clone(),
                target_gateway: fallback_gateway.trim().to_ascii_lowercase(),
                recommended_delay_ms: *delay_ms,
            },
            ProposedAction::Retry { delay_ms } => FailoverDecision::VerifiedAiRetry {
                rule_id: rule.rule_id.clone(),
                target_gateway: primary_gateway.to_string(),
                recommended_delay_ms: *delay_ms,
            },
            ProposedAction::TerminalFail => FailoverDecision::TerminalBlock {
                category: "VerifiedAiTerminal".to_string(),
                reason: format!(
                    "Verified AI rule {} enforced terminal fail for code {}",
                    rule.rule_id, code
                ),
                fraud_alert: false,
            },
            ProposedAction::BlockAndAlert => FailoverDecision::TerminalBlock {
                category: "VerifiedAiFraudBlock".to_string(),
                reason: format!(
                    "Verified AI rule {} blocked code {} with fraud alert",
                    rule.rule_id, code
                ),
                fraud_alert: true,
            },
        };
    }

    // 2. Deterministic O(1) ISO 8583 classification fallback
    match DeclineRouter::classify(code) {
        DeclineCategory::SoftDecline => {
            if let Some(fb) = fallback_gateway {
                FailoverDecision::DeterministicSoftFailover {
                    target_gateway: fb.to_string(),
                    recommended_delay_ms: 250,
                }
            } else {
                FailoverDecision::TerminalBlock {
                    category: "SoftDeclineNoFallback".to_string(),
                    reason: format!("No eligible fallback gateway for soft decline {}", code),
                    fraud_alert: false,
                }
            }
        }
        DeclineCategory::HardDecline => FailoverDecision::TerminalBlock {
            category: "HardDecline".to_string(),
            reason: format!("Hard decline ISO code {} permanently blocked from retry", code),
            fraud_alert: false,
        },
        DeclineCategory::FraudSuspected => FailoverDecision::TerminalBlock {
            category: "FraudSuspected".to_string(),
            reason: format!("Fraud suspected ISO code {} halted with security alert", code),
            fraud_alert: true,
        },
        _ => FailoverDecision::TerminalBlock {
            category: "UnhandledDecline".to_string(),
            reason: format!("Unclassified decline code {} halted safely", code),
            fraud_alert: false,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proof_verifier::{AiRuleProposal, ProofCarryingVerifier};

    #[test]
    fn test_no_decline_requires_no_failover() {
        let registry = LiveRuleRegistry::new();
        let decision = resolve_failover(None, "hdfc_direct", Some("cashfree"), &registry);
        assert_eq!(decision, FailoverDecision::NoneRequired);
    }

    #[test]
    fn test_verified_ai_rule_overrides_default_failover() {
        let verifier = ProofCarryingVerifier::default_strict();
        let mut registry = LiveRuleRegistry::new();

        let proposal = AiRuleProposal {
            rule_id: "ai-orch-91".to_string(),
            decline_code: "91".to_string(),
            proposed_category: DeclineCategory::SoftDecline,
            proposed_action: ProposedAction::SwitchGateway {
                fallback_gateway: "payu".to_string(),
                delay_ms: 300,
            },
            max_retries: 2,
            proof_witness: "iso8583-issuer-timeout-override".to_string(),
        };

        let verified = verifier.verify(proposal).unwrap();
        registry.hot_reload(verified);

        let decision = resolve_failover(Some("91"), "hdfc_direct", Some("cashfree"), &registry);
        assert_eq!(
            decision,
            FailoverDecision::VerifiedAiSwitch {
                rule_id: "ai-orch-91".to_string(),
                target_gateway: "payu".to_string(),
                recommended_delay_ms: 300,
            }
        );
    }

    #[test]
    fn test_soft_decline_uses_deterministic_fallback_without_ai_rule() {
        let registry = LiveRuleRegistry::new();
        let decision = resolve_failover(Some("91"), "hdfc_direct", Some("cashfree"), &registry);
        assert_eq!(
            decision,
            FailoverDecision::DeterministicSoftFailover {
                target_gateway: "cashfree".to_string(),
                recommended_delay_ms: 250,
            }
        );
    }

    #[test]
    fn test_hard_decline_and_fraud_are_terminally_blocked() {
        let registry = LiveRuleRegistry::new();

        let hard = resolve_failover(Some("54"), "hdfc_direct", Some("cashfree"), &registry);
        assert!(matches!(
            hard,
            FailoverDecision::TerminalBlock {
                fraud_alert: false,
                ..
            }
        ));

        let fraud = resolve_failover(Some("43"), "hdfc_direct", Some("cashfree"), &registry);
        assert!(matches!(
            fraud,
            FailoverDecision::TerminalBlock {
                fraud_alert: true,
                ..
            }
        ));
    }
}