from __future__ import annotations

import json
from typing import Any

from . import StepResult, ToolCall, ToolSpec, parse_text_tool_calls


class OpenAIProvider:
    """OpenAI uyumlu herhangi bir uç: OpenAI, Azure OpenAI, vLLM, Ollama, LM Studio...
    OPENAI_API_KEY ve (gerekirse) LLM_BASE_URL kullanır. Şirket verisi dışarı
    çıkmamalıysa yerel bir modeli (ör. Ollama: http://localhost:11434/v1) buraya bağlayın.
    """

    def __init__(self, model: str, max_tokens: int, base_url: str | None = None):
        from openai import OpenAI

        self.client = OpenAI(base_url=base_url) if base_url else OpenAI()
        self.model = model
        self.max_tokens = max_tokens
        self.messages: list[dict[str, Any]] = []

    def start(self, system: str, user: str) -> None:
        self.messages = [{"role": "system", "content": system}, {"role": "user", "content": user}]

    def step(self, tools: list[ToolSpec], force_tool: str | None = None) -> StepResult:
        tool_choice: Any = {"type": "function", "function": {"name": force_tool}} if force_tool else "auto"
        resp = self.client.chat.completions.create(
            model=self.model,
            max_tokens=self.max_tokens,
            messages=self.messages,
            tools=[
                {"type": "function", "function": {"name": t.name, "description": t.description, "parameters": t.input_schema}}
                for t in tools
            ],
            tool_choice=tool_choice,
        )
        msg = resp.choices[0].message
        self.messages.append(msg.model_dump(exclude_none=True))
        out = StepResult(
            text=msg.content or "",
            input_tokens=getattr(resp.usage, "prompt_tokens", 0) or 0,
            output_tokens=getattr(resp.usage, "completion_tokens", 0) or 0,
        )
        for tc in msg.tool_calls or []:
            try:
                args = json.loads(tc.function.arguments or "{}")
            except json.JSONDecodeError:
                args = {}
            out.tool_calls.append(ToolCall(tc.id, tc.function.name, args))
        if not out.tool_calls:
            self._recover_text_tool_calls(out, {t.name for t in tools})
        return out

    def _recover_text_tool_calls(self, out: StepResult, tool_names: set[str]) -> None:
        """Metin olarak yazılmış araç çağrılarını gerçek çağrıya çevirir ve geçmişi buna göre düzeltir,
        böylece ardından gelen 'tool' mesajları geçerli bir tool_call_id'ye bağlanır."""
        calls = parse_text_tool_calls(out.text, tool_names)
        if not calls:
            return
        self._n_text_calls = getattr(self, "_n_text_calls", 0)
        api_calls = []
        for name, args in calls:
            self._n_text_calls += 1
            cid = f"text_call_{self._n_text_calls}"
            out.tool_calls.append(ToolCall(cid, name, args))
            api_calls.append({"id": cid, "type": "function",
                              "function": {"name": name, "arguments": json.dumps(args, ensure_ascii=False)}})
        self.messages[-1] = {"role": "assistant", "content": "", "tool_calls": api_calls}

    def add_user_message(self, text: str) -> None:
        self.messages.append({"role": "user", "content": text})

    def add_tool_results(self, results: list[tuple[str, str]]) -> None:
        for cid, content in results:
            self.messages.append({"role": "tool", "tool_call_id": cid, "content": content})
