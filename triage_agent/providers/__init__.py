"""LLM sağlayıcı soyutlaması. Agent döngüsü sağlayıcıdan bağımsızdır."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass
class ToolSpec:
    name: str
    description: str
    input_schema: dict[str, Any]


@dataclass
class ToolCall:
    id: str
    name: str
    input: dict[str, Any]


@dataclass
class StepResult:
    text: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    input_tokens: int = 0
    output_tokens: int = 0


class Provider(Protocol):
    def start(self, system: str, user: str) -> None: ...
    def step(self, tools: list[ToolSpec], force_tool: str | None = None) -> StepResult: ...
    def add_tool_results(self, results: list[tuple[str, str]]) -> None: ...
    def add_user_message(self, text: str) -> None: ...


def make_provider(name: str, model: str, max_tokens: int, base_url: str = "") -> Provider:
    if name == "anthropic":
        from .anthropic_provider import AnthropicProvider
        return AnthropicProvider(model, max_tokens, base_url or None)
    if name == "openai":
        from .openai_provider import OpenAIProvider
        return OpenAIProvider(model, max_tokens, base_url or None)
    raise ValueError(f"Bilinmeyen LLM_PROVIDER: {name} (anthropic | openai)")
