// Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
// Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

// src/proof_verifier.rs

use axum::Json;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use crate::decline_router::{DeclineCategory, DeclineRouter};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ProposedAction {
    Retry {
        delay_ms: u64,
    },
    SwitchGateway {
        fallback_gateway: String,
        delay_ms: u64,
    },
    TerminalFail,
    BlockAndAlert,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AiRuleProposal {
    pub rule_id: String,
    pub decline_code: String,
    pub proposed_category: DeclineCategory,
    pub proposed_action: ProposedAction,
    pub max_retries: u8,
    pub proof_witness: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InvariantViolation {
    CategoryMismatch {
        expected: DeclineCategory,
        proposed: DeclineCategory,
    },
    RetryOnHardDecline,
    RetryOnFraudSuspected,
    ExcessiveRetryBudget {
        proposed: u8,
        max_allowed: u8,
    },
    BackoffTooShort {
        proposed_ms: u64,
        min_allowed_ms: u64,
    },
    InvalidFallbackGateway,
    MissingProofWitness,
}

/// Capability token proving an AI rule passed all formal safety invariants.
/// Inner field is private so external code cannot forge a VerifiedRule.
#[derive(Debug, Clone, Serialize)]
pub struct VerifiedRule {
    rule: AiRuleProposal,
}

impl VerifiedRule {
    pub fn rule(&self) -> &AiRuleProposal {
        &self.rule
    }
}

pub struct ProofCarryingVerifier {
    pub max_allowed_retries: u8,
    pub min_backoff_ms: u64,
}

impl ProofCarryingVerifier {
    pub fn default_strict() -> Self {
        Self {
            max_allowed_retries: 3,
            min_backoff_ms: 200,
        }
    }

    /// Verifies an untrusted LLM/AI rule proposal against deterministic safety invariants
    pub fn verify(
        &self,
        proposal: AiRuleProposal,
    ) -> Result<VerifiedRule, Vec<InvariantViolation>> {
        let mut violations = Vec::new();

        // 1. Every AI rule must include a non-empty proof witness / audit justification
        if proposal.proof_witness.trim().is_empty() {
            violations.push(InvariantViolation::MissingProofWitness);
        }

        // 2. Cross-check AI's claimed category against deterministic O(1) classifier
        let actual_category = DeclineRouter::classify(&proposal.decline_code);
        if proposal.proposed_category != actual_category {
            violations.push(InvariantViolation::CategoryMismatch {
                expected: actual_category.clone(),
                proposed: proposal.proposed_category.clone(),
            });
        }

        // 3. Enforce global retry ceiling
        if proposal.max_retries > self.max_allowed_retries {
            violations.push(InvariantViolation::ExcessiveRetryBudget {
                proposed: proposal.max_retries,
                max_allowed: self.max_allowed_retries,
            });
        }

        // 4. Block retries/switches on HardDecline or FraudSuspected using actual_category
        let attempts_retry = matches!(
            proposal.proposed_action,
            ProposedAction::Retry { .. } | ProposedAction::SwitchGateway { .. }
        );

        if attempts_retry {
            match actual_category {
                DeclineCategory::HardDecline => {
                    violations.push(InvariantViolation::RetryOnHardDecline);
                }
                DeclineCategory::FraudSuspected => {
                    violations.push(InvariantViolation::RetryOnFraudSuspected);
                }
                _ => {}
            }
        }

        // 5. Validate backoff timing and fallback gateway name
        match &proposal.proposed_action {
            ProposedAction::Retry { delay_ms } => {
                if *delay_ms < self.min_backoff_ms {
                    violations.push(InvariantViolation::BackoffTooShort {
                        proposed_ms: *delay_ms,
                        min_allowed_ms: self.min_backoff_ms,
                    });
                }
            }
            ProposedAction::SwitchGateway {
                fallback_gateway,
                delay_ms,
            } => {
                if fallback_gateway.trim().is_empty() {
                    violations.push(InvariantViolation::InvalidFallbackGateway);
                }
                if *delay_ms < self.min_backoff_ms {
                    violations.push(InvariantViolation::BackoffTooShort {
                        proposed_ms: *delay_ms,
                        min_allowed_ms: self.min_backoff_ms,
                    });
                }
            }
            ProposedAction::TerminalFail | ProposedAction::BlockAndAlert => {}
        }

        if violations.is_empty() {
            Ok(VerifiedRule { rule: proposal })
        } else {
            Err(violations)
        }
    }
}

/// Executor accepts only a VerifiedRule token, enforcing verification at compile time
pub fn apply_verified_rule(verified: &VerifiedRule) -> String {
    let rule = verified.rule();
    match &rule.proposed_action {
        ProposedAction::Retry { delay_ms } => {
            format!("Applied rule {}: retry after {}ms", rule.rule_id, delay_ms)
        }
        ProposedAction::SwitchGateway {
            fallback_gateway,
            delay_ms,
        } => format!(
            "Applied rule {}: switch to {} after {}ms",
            rule.rule_id, fallback_gateway, delay_ms
        ),
        ProposedAction::TerminalFail => {
            format!("Applied rule {}: terminal fail", rule.rule_id)
        }
        ProposedAction::BlockAndAlert => {
            format!("Applied rule {}: block and raise fraud alert", rule.rule_id)
        }
    }
}

fn normalize_code(code: &str) -> String {
    code.trim().to_ascii_uppercase()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HotReloadReceipt {
    pub rule_id: String,
    pub normalized_code: String,
    pub new_version: u64,
    pub promoted_gateway: Option<String>,
    pub execution_message: String,
}

/// In-memory live registry that only accepts compile-time VerifiedRule tokens
#[derive(Debug, Clone, Default, Serialize)]
pub struct LiveRuleRegistry {
    pub version: u64,
    pub active_rules_by_code: HashMap<String, VerifiedRule>,
    pub preferred_gateways: Vec<String>,
}

impl LiveRuleRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Atomically hot-reloads a formally verified rule and updates preferred gateways
    pub fn hot_reload(&mut self, verified: VerifiedRule) -> HotReloadReceipt {
        let execution_message = apply_verified_rule(&verified);
        let rule_id = verified.rule().rule_id.clone();
        let normalized_code = normalize_code(&verified.rule().decline_code);
        let promoted_gateway = match &verified.rule().proposed_action {
            ProposedAction::SwitchGateway {
                fallback_gateway, ..
            } => Some(fallback_gateway.trim().to_ascii_lowercase()),
            _ => None,
        };

        self.active_rules_by_code
            .insert(normalized_code.clone(), verified);
        self.version += 1;
        self.recompute_preferred_gateways();

        HotReloadReceipt {
            rule_id,
            normalized_code,
            new_version: self.version,
            promoted_gateway,
            execution_message,
        }
    }

    pub fn get_active_rule(&self, decline_code: &str) -> Option<&VerifiedRule> {
        let normalized = normalize_code(decline_code);
        self.active_rules_by_code.get(&normalized)
    }

    /// Rolls back an active AI rule for a decline code and recomputes live preferences
    pub fn rollback(&mut self, decline_code: &str) -> bool {
        let normalized = normalize_code(decline_code);
        if self.active_rules_by_code.remove(&normalized).is_some() {
            self.version += 1;
            self.recompute_preferred_gateways();
            true
        } else {
            false
        }
    }

    fn recompute_preferred_gateways(&mut self) {
        let mut gateways = Vec::new();
        for verified in self.active_rules_by_code.values() {
            if let ProposedAction::SwitchGateway {
                fallback_gateway, ..
            } = &verified.rule().proposed_action
            {
                let gw = fallback_gateway.trim().to_ascii_lowercase();
                if !gw.is_empty() && !gateways.contains(&gw) {
                    gateways.push(gw);
                }
            }
        }
        gateways.sort();
        self.preferred_gateways = gateways;
    }
}

#[derive(Debug, Serialize)]
#[serde(tag = "status")]
pub enum VerificationResponse {
    Approved {
        execution_message: String,
        verified_rule: VerifiedRule,
    },
    Rejected {
        rule_id: String,
        violations: Vec<InvariantViolation>,
    },
}

/// Axum HTTP handler: POST /v1/ai/verify-rule (stateless dry-run verification)
pub async fn handle_verify_rule(
    Json(proposal): Json<AiRuleProposal>,
) -> Json<VerificationResponse> {
    let rule_id = proposal.rule_id.clone();
    let verifier = ProofCarryingVerifier::default_strict();

    match verifier.verify(proposal) {
        Ok(verified) => {
            let execution_message = apply_verified_rule(&verified);
            Json(VerificationResponse::Approved {
                execution_message,
                verified_rule: verified,
            })
        }
        Err(violations) => Json(VerificationResponse::Rejected {
            rule_id,
            violations,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_valid_soft_decline_rule_passes() {
        let verifier = ProofCarryingVerifier::default_strict();
        let proposal = AiRuleProposal {
            rule_id: "rule-001".to_string(),
            decline_code: "91".to_string(),
            proposed_category: DeclineCategory::SoftDecline,
            proposed_action: ProposedAction::SwitchGateway {
                fallback_gateway: "cashfree".to_string(),
                delay_ms: 250,
            },
            max_retries: 2,
            proof_witness: "iso8583-soft-timeout-policy-v1".to_string(),
        };

        let verified = verifier.verify(proposal).expect("Valid rule should pass");
        let msg = apply_verified_rule(&verified);
        assert!(msg.contains("switch to cashfree after 250ms"));
    }

    #[test]
    fn test_blocks_retry_on_hard_decline() {
        let verifier = ProofCarryingVerifier::default_strict();
        let proposal = AiRuleProposal {
            rule_id: "rule-002".to_string(),
            decline_code: "54".to_string(),
            proposed_category: DeclineCategory::HardDecline,
            proposed_action: ProposedAction::Retry { delay_ms: 300 },
            max_retries: 1,
            proof_witness: "llm-suggestion".to_string(),
        };

        let violations = verifier.verify(proposal).unwrap_err();
        assert!(violations.contains(&InvariantViolation::RetryOnHardDecline));
    }

    #[test]
    fn test_blocks_llm_hallucination_misclassifying_fraud() {
        let verifier = ProofCarryingVerifier::default_strict();
        let proposal = AiRuleProposal {
            rule_id: "rule-003".to_string(),
            decline_code: "43".to_string(),
            proposed_category: DeclineCategory::SoftDecline,
            proposed_action: ProposedAction::Retry { delay_ms: 500 },
            max_retries: 1,
            proof_witness: "hallucinated-witness".to_string(),
        };

        let violations = verifier.verify(proposal).unwrap_err();
        assert!(violations.contains(&InvariantViolation::CategoryMismatch {
            expected: DeclineCategory::FraudSuspected,
            proposed: DeclineCategory::SoftDecline,
        }));
        assert!(violations.contains(&InvariantViolation::RetryOnFraudSuspected));
    }

    #[test]
    fn test_blocks_excessive_retries_and_short_backoff() {
        let verifier = ProofCarryingVerifier::default_strict();
        let proposal = AiRuleProposal {
            rule_id: "rule-004".to_string(),
            decline_code: "91".to_string(),
            proposed_category: DeclineCategory::SoftDecline,
            proposed_action: ProposedAction::Retry { delay_ms: 50 },
            max_retries: 10,
            proof_witness: "aggressive-retry-policy".to_string(),
        };

        let violations = verifier.verify(proposal).unwrap_err();
        assert!(violations.contains(&InvariantViolation::ExcessiveRetryBudget {
            proposed: 10,
            max_allowed: 3,
        }));
        assert!(violations.contains(&InvariantViolation::BackoffTooShort {
            proposed_ms: 50,
            min_allowed_ms: 200,
        }));
    }

    #[test]
    fn test_blocks_missing_proof_witness_and_empty_fallback() {
        let verifier = ProofCarryingVerifier::default_strict();
        let proposal = AiRuleProposal {
            rule_id: "rule-005".to_string(),
            decline_code: "51".to_string(),
            proposed_category: DeclineCategory::SoftDecline,
            proposed_action: ProposedAction::SwitchGateway {
                fallback_gateway: "   ".to_string(),
                delay_ms: 300,
            },
            max_retries: 2,
            proof_witness: "   ".to_string(),
        };

        let violations = verifier.verify(proposal).unwrap_err();
        assert!(violations.contains(&InvariantViolation::MissingProofWitness));
        assert!(violations.contains(&InvariantViolation::InvalidFallbackGateway));
    }

    #[test]
    fn test_hot_reload_promotes_verified_gateway_and_bumps_version() {
        let verifier = ProofCarryingVerifier::default_strict();
        let mut registry = LiveRuleRegistry::new();

        let proposal = AiRuleProposal {
            rule_id: "rule-live-1".to_string(),
            decline_code: " 91 ".to_string(),
            proposed_category: DeclineCategory::SoftDecline,
            proposed_action: ProposedAction::SwitchGateway {
                fallback_gateway: "Cashfree".to_string(),
                delay_ms: 250,
            },
            max_retries: 2,
            proof_witness: "thompson-bandit-shift-v1".to_string(),
        };

        let verified = verifier.verify(proposal).unwrap();
        let receipt = registry.hot_reload(verified);

        assert_eq!(receipt.new_version, 1);
        assert_eq!(receipt.normalized_code, "91");
        assert_eq!(receipt.promoted_gateway.as_deref(), Some("cashfree"));
        assert_eq!(registry.preferred_gateways, vec!["cashfree".to_string()]);
        assert!(registry.get_active_rule("91").is_some());
    }

    #[test]
    fn test_rejected_rule_never_mutates_live_registry() {
        let verifier = ProofCarryingVerifier::default_strict();
        let registry = LiveRuleRegistry::new();

        let bad_proposal = AiRuleProposal {
            rule_id: "rule-bad-live".to_string(),
            decline_code: "43".to_string(),
            proposed_category: DeclineCategory::SoftDecline,
            proposed_action: ProposedAction::SwitchGateway {
                fallback_gateway: "cashfree".to_string(),
                delay_ms: 250,
            },
            max_retries: 1,
            proof_witness: "bad-llm-witness".to_string(),
        };

        assert!(verifier.verify(bad_proposal).is_err());
        assert_eq!(registry.version, 0);
        assert!(registry.preferred_gateways.is_empty());
    }

    #[test]
    fn test_rollback_removes_rule_and_clears_preferred_gateway() {
        let verifier = ProofCarryingVerifier::default_strict();
        let mut registry = LiveRuleRegistry::new();

        let proposal = AiRuleProposal {
            rule_id: "rule-live-2".to_string(),
            decline_code: "91".to_string(),
            proposed_category: DeclineCategory::SoftDecline,
            proposed_action: ProposedAction::SwitchGateway {
                fallback_gateway: "payu".to_string(),
                delay_ms: 300,
            },
            max_retries: 2,
            proof_witness: "temporary-shift-v1".to_string(),
        };

        let verified = verifier.verify(proposal).unwrap();
        registry.hot_reload(verified);
        assert_eq!(registry.preferred_gateways, vec!["payu".to_string()]);

        assert!(registry.rollback("91"));
        assert_eq!(registry.version, 2);
        assert!(registry.preferred_gateways.is_empty());
        assert!(registry.get_active_rule("91").is_none());
    }
}