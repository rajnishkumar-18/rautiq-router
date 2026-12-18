// Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
// Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

// src/metrics.rs

use std::sync::atomic::{AtomicU64, Ordering};

/// Lock-free telemetry counters using CPU atomics (zero lock contention on hot path)
#[derive(Debug, Default)]
pub struct RouterMetrics {
    pub route_requests_total: AtomicU64,
    pub total_savings_paise: AtomicU64,
    pub pci_violations_blocked_total: AtomicU64,
    pub ai_rules_hot_reloaded_total: AtomicU64,
    pub ai_rules_rejected_total: AtomicU64,
    pub ai_rules_rolled_back_total: AtomicU64,
    pub double_captures_blocked_total: AtomicU64,
    pub idempotent_replays_total: AtomicU64,
    pub shadow_evaluations_total: AtomicU64,
    pub shadow_promotions_blocked_total: AtomicU64,
}

impl RouterMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_route(&self, savings_inr: f64) {
        self.route_requests_total.fetch_add(1, Ordering::Relaxed);
        if savings_inr > 0.0 {
            let paise = (savings_inr * 100.0).round() as u64;
            self.total_savings_paise.fetch_add(paise, Ordering::Relaxed);
        }
    }

    pub fn inc_pci_blocked(&self) {
        self.pci_violations_blocked_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_ai_hot_reloaded(&self) {
        self.ai_rules_hot_reloaded_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_ai_rejected(&self) {
        self.ai_rules_rejected_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_ai_rolled_back(&self) {
        self.ai_rules_rolled_back_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_double_capture_blocked(&self) {
        self.double_captures_blocked_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_idempotent_replay(&self) {
        self.idempotent_replays_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_shadow_eval(&self, promotion_safe: bool) {
        self.shadow_evaluations_total
            .fetch_add(1, Ordering::Relaxed);
        if !promotion_safe {
            self.shadow_promotions_blocked_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Exports metrics in standard Prometheus text exposition format (for Grafana / Prometheus scrape)
    pub fn render_prometheus(&self) -> String {
        let routes = self.route_requests_total.load(Ordering::Relaxed);
        let savings_inr = self.total_savings_paise.load(Ordering::Relaxed) as f64 / 100.0;
        let pci_blocked = self.pci_violations_blocked_total.load(Ordering::Relaxed);
        let ai_reloaded = self.ai_rules_hot_reloaded_total.load(Ordering::Relaxed);
        let ai_rejected = self.ai_rules_rejected_total.load(Ordering::Relaxed);
        let ai_rolled_back = self.ai_rules_rolled_back_total.load(Ordering::Relaxed);
        let double_captures = self.double_captures_blocked_total.load(Ordering::Relaxed);
        let replays = self.idempotent_replays_total.load(Ordering::Relaxed);
        let shadow_total = self.shadow_evaluations_total.load(Ordering::Relaxed);
        let shadow_blocked = self.shadow_promotions_blocked_total.load(Ordering::Relaxed);

        format!(
            "# HELP guardroute_route_requests_total Total payment routing decisions served\n\
             # TYPE guardroute_route_requests_total counter\n\
             guardroute_route_requests_total {routes}\n\
             # HELP guardroute_estimated_savings_inr_total Cumulative MDR fee savings in INR\n\
             # TYPE guardroute_estimated_savings_inr_total counter\n\
             guardroute_estimated_savings_inr_total {savings_inr:.2}\n\
             # HELP guardroute_pci_violations_blocked_total Total raw PAN/CVV payloads rejected\n\
             # TYPE guardroute_pci_violations_blocked_total counter\n\
             guardroute_pci_violations_blocked_total {pci_blocked}\n\
             # HELP guardroute_ai_rules_hot_reloaded_total Verified AI rules hot-reloaded live\n\
             # TYPE guardroute_ai_rules_hot_reloaded_total counter\n\
             guardroute_ai_rules_hot_reloaded_total {ai_reloaded}\n\
             # HELP guardroute_ai_rules_rejected_total Unsafe/hallucinated AI rules blocked by verifier\n\
             # TYPE guardroute_ai_rules_rejected_total counter\n\
             guardroute_ai_rules_rejected_total {ai_rejected}\n\
             # HELP guardroute_ai_rules_rolled_back_total Active AI rules rolled back\n\
             # TYPE guardroute_ai_rules_rolled_back_total counter\n\
             guardroute_ai_rules_rolled_back_total {ai_rolled_back}\n\
             # HELP guardroute_double_captures_blocked_total Duplicate capture attacks blocked by FSM\n\
             # TYPE guardroute_double_captures_blocked_total counter\n\
             guardroute_double_captures_blocked_total {double_captures}\n\
             # HELP guardroute_idempotent_replays_total Network retries safely deduplicated\n\
             # TYPE guardroute_idempotent_replays_total counter\n\
             guardroute_idempotent_replays_total {replays}\n\
             # HELP guardroute_shadow_evaluations_total Total shadow mode evaluations executed\n\
             # TYPE guardroute_shadow_evaluations_total counter\n\
             guardroute_shadow_evaluations_total {shadow_total}\n\
             # HELP guardroute_shadow_promotions_blocked_total Shadow candidates blocked by guardrails\n\
             # TYPE guardroute_shadow_promotions_blocked_total counter\n\
             guardroute_shadow_promotions_blocked_total {shadow_blocked}\n"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lock_free_metric_counters_and_savings_precision() {
        let metrics = RouterMetrics::new();
        metrics.record_route(12.50);
        metrics.record_route(80.25);
        metrics.inc_double_capture_blocked();
        metrics.inc_ai_rejected();
        metrics.record_shadow_eval(true);
        metrics.record_shadow_eval(false);

        assert_eq!(metrics.route_requests_total.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.total_savings_paise.load(Ordering::Relaxed), 9275);
        assert_eq!(
            metrics.double_captures_blocked_total.load(Ordering::Relaxed),
            1
        );
        assert_eq!(metrics.ai_rules_rejected_total.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.shadow_evaluations_total.load(Ordering::Relaxed), 2);
        assert_eq!(
            metrics.shadow_promotions_blocked_total.load(Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn test_prometheus_exposition_format() {
        let metrics = RouterMetrics::new();
        metrics.record_route(150.75);
        metrics.inc_ai_hot_reloaded();

        let output = metrics.render_prometheus();
        assert!(output.contains("guardroute_route_requests_total 1"));
        assert!(output.contains("guardroute_estimated_savings_inr_total 150.75"));
        assert!(output.contains("guardroute_ai_rules_hot_reloaded_total 1"));
    }
}