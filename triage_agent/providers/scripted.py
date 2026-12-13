"""Test için: önceden yazılmış adımları sırayla döndüren sahte LLM."""
from __future__ import annotations

from . import StepResult, ToolCall, ToolSpec


class ScriptedProvider:
    def __init__(self, script: list[list[tuple[str, dict]]]):
        self.script = list(script)
        self.seen_tool_results: list[tuple[str, str]] = []
        self.system = ""
        self.user = ""
        self._n = 0

    def start(self, system: str, user: str) -> None:
        self.system, self.user = system, user

    def step(self, tools: list[ToolSpec], force_tool: str | None = None) -> StepResult:
        calls = self.script.pop(0) if self.script else [("submit_diagnosis", {})]
        out = StepResult(input_tokens=100, output_tokens=50)
        for name, args in calls:
            self._n += 1
            out.tool_calls.append(ToolCall(f"call_{self._n}", name, args))
        return out

    def add_user_message(self, text: str) -> None:
        pass

    def add_tool_results(self, results: list[tuple[str, str]]) -> None:
        self.seen_tool_results.extend(results)
