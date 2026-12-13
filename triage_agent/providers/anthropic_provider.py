from __future__ import annotations

from typing import Any

import anthropic

from . import StepResult, ToolCall, ToolSpec


class AnthropicProvider:
    """Claude API. ANTHROPIC_API_KEY ortam değişkenini kullanır."""

    def __init__(self, model: str, max_tokens: int, base_url: str | None = None):
        self.client = anthropic.Anthropic(base_url=base_url) if base_url else anthropic.Anthropic()
        self.model = model
        self.max_tokens = max_tokens
        self.system = ""
        self.messages: list[dict[str, Any]] = []

    def start(self, system: str, user: str) -> None:
        self.system = system
        self.messages = [{"role": "user", "content": user}]

    def step(self, tools: list[ToolSpec], force_tool: str | None = None) -> StepResult:
        kwargs: dict[str, Any] = {}
        if force_tool:
            kwargs["tool_choice"] = {"type": "tool", "name": force_tool}
        resp = self.client.messages.create(
            model=self.model,
            max_tokens=self.max_tokens,
            system=self.system,
            messages=self.messages,
            tools=[{"name": t.name, "description": t.description, "input_schema": t.input_schema} for t in tools],
            **kwargs,
        )
        self.messages.append({"role": "assistant", "content": [b.model_dump(exclude_none=True) for b in resp.content]})
        out = StepResult(input_tokens=resp.usage.input_tokens, output_tokens=resp.usage.output_tokens)
        for b in resp.content:
            if b.type == "text":
                out.text += b.text
            elif b.type == "tool_use":
                out.tool_calls.append(ToolCall(b.id, b.name, dict(b.input)))
        return out

    def add_user_message(self, text: str) -> None:
        self.messages.append({"role": "user", "content": text})

    def add_tool_results(self, results: list[tuple[str, str]]) -> None:
        self.messages.append(
            {"role": "user", "content": [{"type": "tool_result", "tool_use_id": cid, "content": c} for cid, c in results]}
        )
