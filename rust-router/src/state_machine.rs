// Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
// Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

// src/state_machine.rs

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaymentState {
    Initiated,
    Authorized,
    Captured,
    Failed,
    Refunded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PaymentEvent {
    Authorize { gateway: String },
    Capture { gateway: String },
    Fail { reason: String },
    Refund { reason: String },
}

impl PaymentEvent {
    pub fn label(&self) -> String {
        match self {
            PaymentEvent::Authorize { gateway } => format!("Authorize({})", gateway),
            PaymentEvent::Capture { gateway } => format!("Capture({})", gateway),
            PaymentEvent::Fail { reason } => format!("Fail({})", reason),
            PaymentEvent::Refund { reason } => format!("Refund({})", reason),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StateTransitionError {
    MissingIdempotencyKey,
    DoubleCaptureBlocked {
        transaction_id: String,
    },
    TerminalStateLocked {
        transaction_id: String,
        state: PaymentState,
    },
    InvalidTransition {
        from: PaymentState,
        event: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransitionRecord {
    pub from: PaymentState,
    pub to: PaymentState,
    pub event: String,
    pub idempotency_key: String,
    pub timestamp_ms: u128,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaymentRecord {
    pub transaction_id: String,
    pub amount: f64,
    pub current_state: PaymentState,
    pub gateway: Option<String>,
    pub processed_keys: HashSet<String>,
    pub history: Vec<TransitionRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome")]
pub enum TransitionOutcome {
    Transitioned { record: PaymentRecord },
    IdempotentReplay { record: PaymentRecord },
}

/// Sharded concurrent ledger using DashMap (eliminates global write-lock bottleneck)
#[derive(Debug, Default)]
pub struct PaymentLedger {
    records: DashMap<String, PaymentRecord>,
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

impl PaymentLedger {
    pub fn new() -> Self {
        Self {
            records: DashMap::new(),
        }
    }

    pub fn get(&self, transaction_id: &str) -> Option<PaymentRecord> {
        self.records.get(transaction_id).map(|r| r.clone())
    }

    fn validate_transition(
        current_state: PaymentState,
        transaction_id: &str,
        event: &PaymentEvent,
    ) -> Result<(PaymentState, Option<String>), StateTransitionError> {
        match (current_state, event) {
            (PaymentState::Initiated, PaymentEvent::Authorize { gateway }) => {
                Ok((PaymentState::Authorized, Some(gateway.clone())))
            }
            (PaymentState::Initiated, PaymentEvent::Fail { .. }) => {
                Ok((PaymentState::Failed, None))
            }
            (PaymentState::Authorized, PaymentEvent::Capture { gateway }) => {
                Ok((PaymentState::Captured, Some(gateway.clone())))
            }
            (PaymentState::Authorized, PaymentEvent::Fail { .. }) => {
                Ok((PaymentState::Failed, None))
            }
            (PaymentState::Captured, PaymentEvent::Refund { .. }) => {
                Ok((PaymentState::Refunded, None))
            }
            (PaymentState::Captured, PaymentEvent::Capture { .. }) => {
                Err(StateTransitionError::DoubleCaptureBlocked {
                    transaction_id: transaction_id.to_string(),
                })
            }
            (PaymentState::Failed, _) => Err(StateTransitionError::TerminalStateLocked {
                transaction_id: transaction_id.to_string(),
                state: PaymentState::Failed,
            }),
            (PaymentState::Refunded, _) => Err(StateTransitionError::TerminalStateLocked {
                transaction_id: transaction_id.to_string(),
                state: PaymentState::Refunded,
            }),
            (from, _) => Err(StateTransitionError::InvalidTransition {
                from,
                event: event.label(),
            }),
        }
    }

    /// Applies an atomic per-shard deterministic transition using &self (no global RwLock needed)
    pub fn apply_transition(
        &self,
        transaction_id: &str,
        amount: f64,
        idempotency_key: &str,
        event: PaymentEvent,
    ) -> Result<TransitionOutcome, StateTransitionError> {
        let clean_key = idempotency_key.trim();
        if clean_key.is_empty() {
            return Err(StateTransitionError::MissingIdempotencyKey);
        }

        match self.records.entry(transaction_id.to_string()) {
            Entry::Occupied(mut occ) => {
                let record = occ.get_mut();

                // 1. Idempotent replay: same key retried due to network timeout does not mutate state
                if record.processed_keys.contains(clean_key) {
                    return Ok(TransitionOutcome::IdempotentReplay {
                        record: record.clone(),
                    });
                }

                // 2. Validate strict finite state machine transition
                let (next_state, updated_gateway) =
                    Self::validate_transition(record.current_state, transaction_id, &event)?;

                // 3. Commit audit history and new state within shard lock
                let from_state = record.current_state;
                record.current_state = next_state;
                if let Some(gw) = updated_gateway {
                    record.gateway = Some(gw);
                }
                record.processed_keys.insert(clean_key.to_string());
                record.history.push(TransitionRecord {
                    from: from_state,
                    to: next_state,
                    event: event.label(),
                    idempotency_key: clean_key.to_string(),
                    timestamp_ms: now_ms(),
                });

                Ok(TransitionOutcome::Transitioned {
                    record: record.clone(),
                })
            }
            Entry::Vacant(vac) => {
                // Validate transition from Initiated before inserting into ledger
                let (next_state, updated_gateway) =
                    Self::validate_transition(PaymentState::Initiated, transaction_id, &event)?;

                let mut processed_keys = HashSet::new();
                processed_keys.insert(clean_key.to_string());

                let record = PaymentRecord {
                    transaction_id: transaction_id.to_string(),
                    amount,
                    current_state: next_state,
                    gateway: updated_gateway,
                    processed_keys,
                    history: vec![TransitionRecord {
                        from: PaymentState::Initiated,
                        to: next_state,
                        event: event.label(),
                        idempotency_key: clean_key.to_string(),
                        timestamp_ms: now_ms(),
                    }],
                };

                vac.insert(record.clone());
                Ok(TransitionOutcome::Transitioned { record })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn test_happy_path_authorize_capture_refund() {
        let ledger = PaymentLedger::new();

        let r1 = ledger
            .apply_transition(
                "tx-100",
                1500.0,
                "key-1",
                PaymentEvent::Authorize {
                    gateway: "razorpay".to_string(),
                },
            )
            .unwrap();
        assert!(matches!(
            r1,
            TransitionOutcome::Transitioned { ref record } if record.current_state == PaymentState::Authorized
        ));

        let r2 = ledger
            .apply_transition(
                "tx-100",
                1500.0,
                "key-2",
                PaymentEvent::Capture {
                    gateway: "razorpay".to_string(),
                },
            )
            .unwrap();
        assert!(matches!(
            r2,
            TransitionOutcome::Transitioned { ref record } if record.current_state == PaymentState::Captured
        ));

        let r3 = ledger
            .apply_transition(
                "tx-100",
                1500.0,
                "key-3",
                PaymentEvent::Refund {
                    reason: "customer_request".to_string(),
                },
            )
            .unwrap();
        assert!(matches!(
            r3,
            TransitionOutcome::Transitioned { ref record } if record.current_state == PaymentState::Refunded
        ));

        let stored = ledger.get("tx-100").unwrap();
        assert_eq!(stored.history.len(), 3);
    }

    #[test]
    fn test_blocks_double_capture_with_new_key() {
        let ledger = PaymentLedger::new();

        ledger
            .apply_transition(
                "tx-200",
                2500.0,
                "key-1",
                PaymentEvent::Authorize {
                    gateway: "cashfree".to_string(),
                },
            )
            .unwrap();

        ledger
            .apply_transition(
                "tx-200",
                2500.0,
                "key-2",
                PaymentEvent::Capture {
                    gateway: "cashfree".to_string(),
                },
            )
            .unwrap();

        let err = ledger
            .apply_transition(
                "tx-200",
                2500.0,
                "key-3-duplicate-attempt",
                PaymentEvent::Capture {
                    gateway: "cashfree".to_string(),
                },
            )
            .unwrap_err();

        assert_eq!(
            err,
            StateTransitionError::DoubleCaptureBlocked {
                transaction_id: "tx-200".to_string()
            }
        );
    }

    #[test]
    fn test_idempotent_replay_does_not_mutate_state() {
        let ledger = PaymentLedger::new();

        ledger
            .apply_transition(
                "tx-201",
                999.0,
                "key-auth",
                PaymentEvent::Authorize {
                    gateway: "hdfc_direct".to_string(),
                },
            )
            .unwrap();

        ledger
            .apply_transition(
                "tx-201",
                999.0,
                "key-cap",
                PaymentEvent::Capture {
                    gateway: "hdfc_direct".to_string(),
                },
            )
            .unwrap();

        let replay = ledger
            .apply_transition(
                "tx-201",
                999.0,
                "key-cap",
                PaymentEvent::Capture {
                    gateway: "hdfc_direct".to_string(),
                },
            )
            .unwrap();

        assert!(matches!(
            replay,
            TransitionOutcome::IdempotentReplay { ref record }
                if record.current_state == PaymentState::Captured && record.history.len() == 2
        ));
    }

    #[test]
    fn test_blocks_capture_before_authorization() {
        let ledger = PaymentLedger::new();

        let err = ledger
            .apply_transition(
                "tx-300",
                500.0,
                "key-1",
                PaymentEvent::Capture {
                    gateway: "razorpay".to_string(),
                },
            )
            .unwrap_err();

        assert!(matches!(
            err,
            StateTransitionError::InvalidTransition {
                from: PaymentState::Initiated,
                ..
            }
        ));
        assert!(ledger.get("tx-300").is_none());
    }

    #[test]
    fn test_terminal_states_are_permanently_locked() {
        let ledger = PaymentLedger::new();

        ledger
            .apply_transition(
                "tx-400",
                1200.0,
                "key-fail",
                PaymentEvent::Fail {
                    reason: "hard_decline_14".to_string(),
                },
            )
            .unwrap();

        let err = ledger
            .apply_transition(
                "tx-400",
                1200.0,
                "key-retry",
                PaymentEvent::Authorize {
                    gateway: "cashfree".to_string(),
                },
            )
            .unwrap_err();

        assert_eq!(
            err,
            StateTransitionError::TerminalStateLocked {
                transaction_id: "tx-400".to_string(),
                state: PaymentState::Failed,
            }
        );
    }

    #[test]
    fn test_rejects_empty_idempotency_key() {
        let ledger = PaymentLedger::new();

        let err = ledger
            .apply_transition(
                "tx-500",
                100.0,
                "   ",
                PaymentEvent::Authorize {
                    gateway: "payu".to_string(),
                },
            )
            .unwrap_err();

        assert_eq!(err, StateTransitionError::MissingIdempotencyKey);
    }

    #[test]
    fn test_concurrent_sharded_transitions_across_threads() {
        let ledger = Arc::new(PaymentLedger::new());
        let mut handles = Vec::new();

        for i in 0..8 {
            let shared_ledger = Arc::clone(&ledger);
            handles.push(thread::spawn(move || {
                let tx_id = format!("tx-conc-{}", i);
                shared_ledger
                    .apply_transition(
                        &tx_id,
                        1000.0,
                        &format!("auth-{}", i),
                        PaymentEvent::Authorize {
                            gateway: "hdfc_direct".to_string(),
                        },
                    )
                    .unwrap();

                shared_ledger
                    .apply_transition(
                        &tx_id,
                        1000.0,
                        &format!("cap-{}", i),
                        PaymentEvent::Capture {
                            gateway: "hdfc_direct".to_string(),
                        },
                    )
                    .unwrap();

                let dup_err = shared_ledger
                    .apply_transition(
                        &tx_id,
                        1000.0,
                        &format!("dup-{}", i),
                        PaymentEvent::Capture {
                            gateway: "hdfc_direct".to_string(),
                        },
                    )
                    .unwrap_err();

                assert_eq!(
                    dup_err,
                    StateTransitionError::DoubleCaptureBlocked {
                        transaction_id: tx_id
                    }
                );
            }));
        }

        for h in handles {
            h.join().unwrap();
        }
    }
}