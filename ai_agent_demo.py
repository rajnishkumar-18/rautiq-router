#!/usr/bin/env python3
# Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
# Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

"""
Rautiq Pay — Autonomous AI Routing Agent Demo
Demonstrates the closed-loop flow:
1. Scrape live Prometheus /metrics from the Rust engine
2. Act 1 (Guardrail Proof): Send an unsafe/hallucinated rule -> Rust blocks it
3. Act 2 (Autonomous Hot-Reload): Generate a valid proof-carrying rule -> Rust hot-reloads it
4. Act 3 (Verification): Re-check /metrics & /v1/ai/active-rules to verify state delta
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from typing import Any, Literal

import requests
from pydantic import BaseModel, Field

# Optional live LLM support via Google GenAI SDK
try:
    from google import genai
    from google.genai import types

    HAS_GENAI = True
except ImportError:
    HAS_GENAI = False

# ANSI colors for clean terminal demo output
GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
CYAN = "\033[96m"
BOLD = "\033[1m"
DIM = "\033[2m"
RESET = "\033[0m"


# Flat Pydantic schema for reliable LLM structured output
class LLMRuleDraft(BaseModel):
    rule_id: str = Field(description="Unique kebab-case rule ID, e.g. ai-timeout-shift-001")
    decline_code: str = Field(description="Observed gateway decline code, e.g. GATEWAY_TIMEOUT")
    proposed_category: Literal["SoftDecline", "HardDecline", "SystemError"]
    fallback_gateway: Literal["razorpay", "cashfree"]
    delay_ms: int = Field(description="Backoff delay before fallback in ms (between 200 and 1000)")
    max_retries: int = Field(
        description="Max retry attempts (1 to 3 for SoftDecline/SystemError, 0 for HardDecline)"
    )
    proof_witness: str = Field(description="Deterministic witness tag, e.g. iso8583-timeout-shift-v1")
    reasoning: str = Field(description="Short one-line explanation tied to live metrics")


def to_rust_payload(draft: LLMRuleDraft) -> dict[str, Any]:
    """Convert flat LLM output into Rust serde's externally-tagged enum JSON."""
    return {
        "rule_id": draft.rule_id,
        "decline_code": draft.decline_code,
        "proposed_category": draft.proposed_category,
        "proposed_action": {
            "SwitchGateway": {
                "fallback_gateway": draft.fallback_gateway,
                "delay_ms": draft.delay_ms,
            }
        },
        "max_retries": draft.max_retries,
        "proof_witness": draft.proof_witness,
    }


def banner(title: str) -> None:
    print(f"\n{BOLD}{CYAN}{'=' * 68}")
    print(f"  {title}")
    print(f"{'=' * 68}{RESET}")


def parse_prometheus_metrics(raw_text: str) -> dict[str, float]:
    """Parse Prometheus text exposition format into aggregated metric totals."""
    metrics: dict[str, float] = {}
    pattern = re.compile(
        r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^}]*\})?\s+([-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)$"
    )
    for line in raw_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = pattern.match(line)
        if match:
            name, value = match.group(1), float(match.group(2))
            metrics[name] = metrics.get(name, 0.0) + value
    return metrics


def scrape_metrics(base_url: str) -> dict[str, float]:
    url = f"{base_url.rstrip('/')}/metrics"
    resp = requests.get(url, timeout=3)
    resp.raise_for_status()
    return parse_prometheus_metrics(resp.text)


def print_metrics_summary(metrics: dict[str, float]) -> None:
    interesting = {
        k: v
        for k, v in metrics.items()
        if any(prefix in k for prefix in ("guardroute", "rautiq", "ai_", "route", "savings"))
    }
    target = interesting if interesting else dict(list(metrics.items())[:8])
    if not target:
        print(f"  {YELLOW}No metrics counters found yet (send some traffic to /v1/route first).{RESET}")
        return
    for key, val in sorted(target.items()):
        val_fmt = f"{val:.2f}" if val % 1 else f"{int(val)}"
        print(f"  {DIM}•{RESET} {key}: {BOLD}{val_fmt}{RESET}")


def post_rule(base_url: str, payload: dict[str, Any]) -> tuple[int, float, str]:
    url = f"{base_url.rstrip('/')}/v1/ai/apply-rule"
    start = time.perf_counter()
    resp = requests.post(url, json=payload, timeout=5)
    elapsed_ms = (time.perf_counter() - start) * 1000
    try:
        body = json.dumps(resp.json(), indent=2)
    except ValueError:
        body = resp.text.strip() or "(empty response)"
    return resp.status_code, elapsed_ms, body


def fetch_active_rules(base_url: str) -> None:
    url = f"{base_url.rstrip('/')}/v1/ai/active-rules"
    try:
        resp = requests.get(url, timeout=3)
        if resp.status_code == 200:
            print(f"{BOLD}Active Rules in Rust Hot-Path:{RESET}")
            print(json.dumps(resp.json(), indent=2))
        else:
            print(f"{DIM}GET /v1/ai/active-rules returned HTTP {resp.status_code} (skipped).{RESET}")
    except requests.RequestException as exc:
        print(f"{DIM}Could not query /v1/ai/active-rules: {exc}{RESET}")


def generate_valid_rule(
    metrics: dict[str, float],
    decline_code: str,
    failing_gateway: str,
    use_mock: bool,
    model_name: str,
) -> LLMRuleDraft:
    fallback = "cashfree" if failing_gateway == "razorpay" else "razorpay"

    if not use_mock and HAS_GENAI and os.getenv("GEMINI_API_KEY"):
        print(f"  {CYAN}Calling Gemini ({model_name}) with structured Pydantic schema...{RESET}")
        client = genai.Client()
        prompt = f"""
You are the Autonomous Routing Agent for Rautiq Pay, an ultra-low-latency Indian payment router.

Live Prometheus metrics snapshot:
{json.dumps(metrics, indent=2)}

Incident alert:
- Primary gateway `{failing_gateway}` is experiencing elevated `{decline_code}` errors.
- Healthy fallback gateway available: `{fallback}`.

Generate ONE safe, proof-carrying routing rule:
- Use `proposed_category = "SystemError"` for `GATEWAY_TIMEOUT`
- Route to `fallback_gateway = "{fallback}"` with `delay_ms` between 250 and 500 (strictly >= 200)
- Keep `max_retries` <= 2 to prevent double-captures or retry storms
- Set `proof_witness = "iso8583-timeout-shift-v1"`
"""
        response = client.models.generate_content(
            model=model_name,
            contents=prompt,
            config=types.GenerateContentConfig(
                response_mime_type="application/json",
                response_schema=LLMRuleDraft,
                temperature=0.1,
            ),
        )
        return LLMRuleDraft.model_validate_json(response.text)

    mode_reason = "flag --mock-llm set" if use_mock else "GEMINI_API_KEY not set (fallback mode)"
    print(f"  {YELLOW}Using deterministic agent policy ({mode_reason}).{RESET}")
    return LLMRuleDraft(
        rule_id=f"ai-timeout-shift-{int(time.time()) % 10000}",
        decline_code=decline_code,
        proposed_category="SystemError",
        fallback_gateway=fallback,
        delay_ms=250,
        max_retries=2,
        proof_witness="iso8583-timeout-shift-v1",
        reasoning=(
            f"Detected {decline_code} spike on {failing_gateway}; shifting traffic to "
            f"{fallback} with 250ms backoff and max 2 retries."
        ),
    )


def run_demo(args: argparse.Namespace) -> None:
    # Step 1: Scrape baseline telemetry
    banner("STEP 1: LIVE TELEMETRY INGESTION (GET /metrics)")
    try:
        before_metrics = scrape_metrics(args.base_url)
    except requests.RequestException as exc:
        print(f"{RED}Failed to connect to Rust engine at {args.base_url}: {exc}{RESET}")
        print(f"{YELLOW}Tip: Pehle Rust server start karo (`cargo run --release`) on port 8080.{RESET}")
        sys.exit(1)

    print(f"{GREEN}Connected to {args.base_url}/metrics{RESET}")
    print_metrics_summary(before_metrics)

    # Step 2: Act 1 — Adversarial / Hallucinated Rule (Guardrail Demo)
    banner("STEP 2: ACT 1 — HALLUCINATED / UNSAFE RULE (GUARDRAIL TEST)")
    unsafe_payload = {
        "rule_id": "ai-hallucinated-unsafe-001",
        "decline_code": "INSUFFICIENT_FUNDS",
        "proposed_category": "SoftDecline",  # Unsafe: Hard decline misclassified as soft
        "proposed_action": {
            "SwitchGateway": {
                "fallback_gateway": "cashfree",
                "delay_ms": 50,
            }
        },
        "max_retries": 7,  # Unsafe retry storm
        "proof_witness": "unverified-llm-guess",
    }
    print(f"{BOLD}Injecting adversarial AI payload (HardDecline + 7 retries + invalid witness):{RESET}")
    print(json.dumps(unsafe_payload, indent=2))

    status, latency_ms, body = post_rule(args.base_url, unsafe_payload)
    if 400 <= status < 500:
        print(f"\n{GREEN}{BOLD}BLOCKED BY RUST GUARDRAIL{RESET} (HTTP {status} in {latency_ms:.2f} ms)")
        print(f"{DIM}Engine response:{RESET}\n{body}")
    else:
        print(f"\n{RED}{BOLD}UNEXPECTED STATUS: HTTP {status}{RESET} ({latency_ms:.2f} ms)")
        print(body)

    # Step 3: Act 2 — Valid Proof-Carrying Rule (Autonomous Hot-Reload)
    banner("STEP 3: ACT 2 — AUTONOMOUS VALID RULE + HOT-RELOAD")
    draft = generate_valid_rule(
        metrics=before_metrics,
        decline_code=args.decline_code,
        failing_gateway=args.failing_gateway,
        use_mock=args.mock_llm,
        model_name=args.model,
    )
    print(f"{BOLD}Agent Reasoning:{RESET} {draft.reasoning}")
    valid_payload = to_rust_payload(draft)
    print(f"{BOLD}Sending proof-carrying payload to POST /v1/ai/apply-rule:{RESET}")
    print(json.dumps(valid_payload, indent=2))

    status, latency_ms, body = post_rule(args.base_url, valid_payload)
    if 200 <= status < 300:
        print(f"\n{GREEN}{BOLD}HOT-RELOADED INTO RUST ENGINE{RESET} (HTTP {status} in {latency_ms:.2f} ms)")
        print(f"{DIM}Engine response:{RESET}\n{body}")
    else:
        print(f"\n{RED}{BOLD}RULE REJECTED: HTTP {status}{RESET} ({latency_ms:.2f} ms)")
        print(f"{YELLOW}Check if your Rust struct expects a slightly different field/enum name:{RESET}\n{body}")

    # Step 4: Verification
    banner("STEP 4: POST-RELOAD TELEMETRY & ACTIVE STATE CHECK")
    after_metrics = scrape_metrics(args.base_url)
    print_metrics_summary(after_metrics)
    print()
    fetch_active_rules(args.base_url)


def main() -> None:
    parser = argparse.ArgumentParser(description="Rautiq Pay Autonomous AI Routing Agent")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080", help="Rust engine base URL")
    parser.add_argument("--decline-code", default="GATEWAY_TIMEOUT", help="Simulated decline trigger")
    parser.add_argument(
        "--failing-gateway", default="razorpay", choices=["razorpay", "cashfree"], help="Degraded gateway"
    )
    parser.add_argument("--model", default="gemini-2.5-flash", help="Gemini model ID")
    parser.add_argument("--mock-llm", action="store_true", help="Skip live LLM call and use deterministic policy")
    parser.add_argument("--watch", action="store_true", help="Continuously poll /metrics every N seconds")
    parser.add_argument("--interval", type=int, default=10, help="Watch mode polling interval (seconds)")
    args = parser.parse_args()

    if not args.watch:
        run_demo(args)
        return

    print(f"{CYAN}Starting continuous watch loop (every {args.interval}s). Press Ctrl+C to stop.{RESET}")
    try:
        while True:
            run_demo(args)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print(f"\n{YELLOW}Agent stopped.{RESET}")


if __name__ == "__main__":
    main()