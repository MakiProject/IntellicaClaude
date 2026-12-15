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


def iter_json_objects(text: str):
    """Metindeki üst düzey JSON nesnelerini sırayla döndürür (bozuk/yarım olanları atlar)."""
    import json

    dec = json.JSONDecoder()
    i = text.find("{")
    while i != -1:
        try:
            obj, end = dec.raw_decode(text, i)
        except json.JSONDecodeError:
            i = text.find("{", i + 1)
            continue
        if isinstance(obj, dict):
            yield obj
        i = text.find("{", end)


def parse_text_tool_calls(text: str, tool_names: set[str]) -> list[tuple[str, dict[str, Any]]]:
    """Küçük/yerel modeller (ör. Qwen + Ollama) araç çağrısını gerçek tool_call yerine
    metin olarak yazabilir: {"name": "x", "arguments": {...}} (bazen <tool_call> etiketi içinde).
    Yalnızca bilinen araç adlarını kabul eder."""
    calls: list[tuple[str, dict[str, Any]]] = []
    if not text or "{" not in text:
        return calls
    for obj in iter_json_objects(text):
        name = obj.get("name")
        args = obj.get("arguments", obj.get("parameters", {}))
        if isinstance(args, str):
            import json

            try:
                args = json.loads(args)
            except json.JSONDecodeError:
                continue
        if name in tool_names and isinstance(args, dict):
            calls.append((name, args))
    return calls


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
