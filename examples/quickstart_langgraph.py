"""Quickstart: Guard a LangGraph / CrewAI agent handoff with swarmpulse."""

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "sdk", "python")))
from swarmpulse_client import SwarmPulseCircuitBreakerError, SwarmPulseClient

client = SwarmPulseClient("http://localhost:4318")

try:
    res = client.emit_langgraph(
        thread_id="lg-quickstart-101",
        node="Planner",
        next_node="Coder",
        root_query="Implement token bucket rate limiter in Go",
        content="Design thread-safe per-IP token bucket middleware.",
        model="gpt-4o",
    )
    print("Verdict:", res["verdicts"][0]["action"], "novelty:", res["verdicts"][0]["novelty_delta"])
except SwarmPulseCircuitBreakerError as exc:
    print("Circuit breaker halted runaway loop:", exc)
