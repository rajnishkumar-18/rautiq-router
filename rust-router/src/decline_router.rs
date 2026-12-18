// Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
// Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

// src/decline_router.rs

use serde::{Deserialize, Serialize};
use axum::Json;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeclineCategory {
    SoftDecline,    // Safe to retry on same or fallback gateway
    HardDecline,    // Terminal failure - never retry
    FraudSuspected, // Block immediately and raise fraud alert
    SystemError,    // Gateway or network timeout/error
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoutingAction {
    RetrySameGateway {
        delay_ms: u64,
        next_attempt: u8,
    },
    SwitchGateway {
        fallback_gateway: String,
        delay_ms: u64,
        next_attempt: u8,
    },
    TerminalFail {
        reason: String,
    },
    BlockAndAlert {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeclineDecision {
    pub normalized_code: String,
    pub category: DeclineCategory,
    pub action: RoutingAction,
}

pub struct DeclineRouter;

impl DeclineRouter {
    /// Trims whitespace and converts raw error codes to UPPERCASE
    pub fn normalize(code: &str) -> String {
        code.trim().to_uppercase()
    }

    /// Classifies ISO 8583 or gateway decline codes in O(1) time
    pub fn classify(code: &str) -> DeclineCategory {
        let normalized = Self::normalize(code);
        match normalized.as_str() {
            // Soft Declines (Safe to retry)
            "51" | "INSUFFICIENT_FUNDS" | "91" | "ISSUER_TIMEOUT" | "61" => {
                DeclineCategory::SoftDecline
            }
            // Hard Declines (Never retry)
            "05" | "DO_NOT_HONOR" | "14" | "INVALID_CARD" | "54" | "EXPIRED_CARD" => {
                DeclineCategory::HardDecline
            }
            // Fraud Suspected (Block and alert)
            "41" | "LOST_CARD" | "43" | "STOLEN_CARD" | "59" | "SUSPECTED_FRAUD" => {
                DeclineCategory::FraudSuspected
            }
            // Fallback for all other technical/network errors
            _ => DeclineCategory::SystemError,
        }
    }

    /// Computes deterministic retry/failover action with exponential backoff
    pub fn decide(
        code: &str,
        current_attempt: u8,
        max_retries: u8,
        current_gateway: &str,
        fallback_gateway: Option<&str>,
    ) -> DeclineDecision {
        let normalized_code = Self::normalize(code);
        let category = Self::classify(&normalized_code);

        let action = match category {
            DeclineCategory::FraudSuspected => RoutingAction::BlockAndAlert {
                reason: format!("Fraud suspected for code {}", normalized_code),
            },
            DeclineCategory::HardDecline => RoutingAction::TerminalFail {
                reason: format!("Hard decline ({}) - retries forbidden", normalized_code),
            },
            DeclineCategory::SoftDecline | DeclineCategory::SystemError => {
                if current_attempt >= max_retries {
                    RoutingAction::TerminalFail {
                        reason: format!(
                            "Max retries ({}) exhausted for code {}",
                            max_retries, normalized_code
                        ),
                    }
                } else {
                    // Exponential backoff: 200ms, 400ms, 800ms... capped at 2^5
                    let delay_ms = 200u64 * (1u64 << current_attempt.min(5));
                    let next_attempt = current_attempt + 1;

                    match fallback_gateway {
                        Some(fb) if !fb.trim().is_empty() && fb != current_gateway => {
                            RoutingAction::SwitchGateway {
                                fallback_gateway: fb.to_string(),
                                delay_ms,
                                next_attempt,
                            }
                        }
                        _ => RoutingAction::RetrySameGateway {
                            delay_ms,
                            next_attempt,
                        },
                    }
                }
            }
        };

        DeclineDecision {
            normalized_code,
            category,
            action,
        }
    }
}
#[derive(Debug, Deserialize)]
pub struct DeclineRequest {
    pub decline_code: String,
    pub current_attempt: u8,
    pub max_retries: u8,
    pub current_gateway: String,
    pub fallback_gateway: Option<String>,
}

/// Axum HTTP handler: POST /v1/decline/decide
pub async fn handle_decline(
    Json(payload): Json<DeclineRequest>,
) -> Json<DeclineDecision> {
    let decision = DeclineRouter::decide(
        &payload.decline_code,
        payload.current_attempt,
        payload.max_retries,
        &payload.current_gateway,
        payload.fallback_gateway.as_deref(),
    );
    Json(decision)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalization_and_classification() {
        assert_eq!(DeclineRouter::classify(" 51 "), DeclineCategory::SoftDecline);
        assert_eq!(
            DeclineRouter::classify(" stolen_card "),
            DeclineCategory::FraudSuspected
        );
        assert_eq!(
            DeclineRouter::classify("expired_card"),
            DeclineCategory::HardDecline
        );
        assert_eq!(
            DeclineRouter::classify("UNKNOWN_99"),
            DeclineCategory::SystemError
        );
    }

    #[test]
    fn test_soft_decline_switches_to_fallback() {
        let decision = DeclineRouter::decide("91", 0, 2, "razorpay", Some("cashfree"));
        assert_eq!(decision.category, DeclineCategory::SoftDecline);
        assert_eq!(
            decision.action,
            RoutingAction::SwitchGateway {
                fallback_gateway: "cashfree".to_string(),
                delay_ms: 200,
                next_attempt: 1,
            }
        );
    }

    #[test]
    fn test_retry_same_gateway_when_no_fallback() {
        let decision = DeclineRouter::decide("51", 1, 2, "razorpay", None);
        assert_eq!(
            decision.action,
            RoutingAction::RetrySameGateway {
                delay_ms: 400,
                next_attempt: 2,
            }
        );
    }

    #[test]
    fn test_max_retries_exhausted() {
        let decision = DeclineRouter::decide("51", 2, 2, "razorpay", Some("cashfree"));
        assert!(matches!(decision.action, RoutingAction::TerminalFail { .. }));
    }

    #[test]
    fn test_hard_decline_and_fraud_never_retry() {
        let hard = DeclineRouter::decide("14", 0, 3, "razorpay", Some("cashfree"));
        assert!(matches!(hard.action, RoutingAction::TerminalFail { .. }));

        let fraud = DeclineRouter::decide("43", 0, 3, "razorpay", Some("cashfree"));
        assert!(matches!(fraud.action, RoutingAction::BlockAndAlert { .. }));
    }
}