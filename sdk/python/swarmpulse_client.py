"""Zero-dependency Python client for swarmpulse multi-agent observability."""

from __future__ import annotations

import functools
import json
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, Optional


class SwarmPulseCircuitBreakerError(RuntimeError):
    """Raised when swarmpulse blocks an inter-agent turn with HTTP 429."""

    def __init__(self, verdict: Dict[str, Any]) -> None:
        self.verdict = verdict
        reason = verdict.get("reason", "circuit breaker tripped")
        super().__init__(f"swarmpulse blocked transition: {reason}")


class SwarmPulseClient:
    """Lightweight HTTP client using Python's standard library only."""

    def __init__(self, base_url: str = "http://localhost:4318", timeout: float = 2.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def emit(
        self,
        trace_id: str,
        source_agent: str,
        target_agent: str,
        content: str,
        *,
        root_query: str = "",
        task_id: str = "",
        state: str = "IN_PROGRESS",
        waiting_for: str = "",
        framework: str = "generic",
        model: str = "",
        input_tokens: int = 0,
        output_tokens: int = 0,
        tool_name: str = "",
        tool_args: str = "",
        raise_on_block: bool = True,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "trace_id": trace_id,
            "source_agent": source_agent,
            "target_agent": target_agent,
            "content": content,
            "state": state,
            "framework": framework,
        }
        if root_query:
            payload["root_query"] = root_query
        if task_id:
            payload["task_id"] = task_id
        if waiting_for:
            payload["waiting_for"] = waiting_for
        if model:
            payload["model"] = model
        if input_tokens:
            payload["input_tokens"] = input_tokens
        if output_tokens:
            payload["output_tokens"] = output_tokens
        if tool_name:
            payload["tool_name"] = tool_name
        if tool_args:
            payload["tool_args"] = tool_args

        return self._post("/v1/messages", payload, raise_on_block=raise_on_block)

    def emit_langgraph(
        self,
        thread_id: str,
        node: str,
        next_node: str,
        content: str,
        root_query: str = "",
        model: str = "",
    ) -> Dict[str, Any]:
        return self._post(
            "/v1/messages",
            {
                "thread_id": thread_id,
                "node": node,
                "next_node": next_node,
                "content": content,
                "root_query": root_query,
                "model": model,
            },
        )

    def emit_crewai(
        self,
        crew_id: str,
        delegated_by: str,
        coworker: str,
        task: str,
        state: str = "IN_PROGRESS",
        waiting_for: str = "",
    ) -> Dict[str, Any]:
        return self._post(
            "/v1/messages",
            {
                "crew_id": crew_id,
                "delegated_by": delegated_by,
                "coworker": coworker,
                "task": task,
                "state": state,
                "waiting_for": waiting_for,
            },
        )

    def guard_handoff(
        self,
        trace_id: str,
        source_agent: str,
        target_agent: str,
        root_query: str = "",
    ) -> Callable[[Callable[..., str]], Callable[..., str]]:
        """Decorator that checks a string-returning agent step before returning control."""

        def decorator(fn: Callable[..., str]) -> Callable[..., str]:
            @functools.wraps(fn)
            def wrapper(*args: Any, **kwargs: Any) -> str:
                output = fn(*args, **kwargs)
                resp = self.emit(
                    trace_id=trace_id,
                    source_agent=source_agent,
                    target_agent=target_agent,
                    content=str(output),
                    root_query=root_query,
                )
                verdicts = resp.get("verdicts") or []
                if verdicts and verdicts[0].get("action") == "arbitrate":
                    prompt = verdicts[0].get("injected_prompt", "")
                    if prompt:
                        return f"[SUPERVISOR ARBITRATION: {prompt}]\n\n{output}"
                return output

            return wrapper

        return decorator

    def _post(
        self, path: str, payload: Dict[str, Any], *, raise_on_block: bool = True
    ) -> Dict[str, Any]:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            parsed: Dict[str, Any] = {}
            try:
                parsed = json.loads(body)
            except json.JSONDecodeError:
                parsed = {"error": body}
            if exc.code == 429 and raise_on_block:
                raise SwarmPulseCircuitBreakerError(parsed.get("verdict", parsed)) from exc
            raise RuntimeError(f"swarmpulse HTTP {exc.code}: {body}") from exc
