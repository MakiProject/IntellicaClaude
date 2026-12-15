"""Yerel modellerin (Qwen + Ollama) araç çağrısını metin olarak yazması."""
import json
from types import SimpleNamespace

from triage_agent.agent import _diagnosis_from_text, triage
from triage_agent.providers import StepResult, ToolSpec, parse_text_tool_calls
from triage_agent.providers.openai_provider import OpenAIProvider
from triage_agent.providers.scripted import ScriptedProvider
from tests.test_agent import DIAG, env  # noqa: F401  (fixture)

NAMES = {"get_task_history", "search_log", "submit_diagnosis"}
QWEN_TEXT = ' Ronaldo\n{"name": "get_task_history", "arguments": {"limit": 5}} </tool_call>'


def test_parse_text_tool_calls():
    assert parse_text_tool_calls(QWEN_TEXT, NAMES) == [("get_task_history", {"limit": 5})]
    two = '<tool_call>{"name":"search_log","arguments":"{\\"pattern\\": \\"ERROR\\"}"}</tool_call>\n' \
          '<tool_call>{"name":"get_task_history","arguments":{}}</tool_call>'
    assert parse_text_tool_calls(two, NAMES) == [("search_log", {"pattern": "ERROR"}), ("get_task_history", {})]
    assert parse_text_tool_calls('{"name": "drop_table", "arguments": {}}', NAMES) == []  # bilinmeyen araç
    assert parse_text_tool_calls('{"name": "submit_diagnosis", "arguments": {"category": "kod', NAMES) == []  # yarım


def test_wrapped_diagnosis_from_text():
    text = " Ronaldo\n" + json.dumps({"name": "submit_diagnosis", "arguments": DIAG}, ensure_ascii=False)
    d = _diagnosis_from_text(text)
    assert d and d["category"] == "kod_hatasi"


def test_agent_accepts_wrapped_text_diagnosis(env):  # noqa: F811
    s, mock, mem = env

    class Wrapped(ScriptedProvider):
        def step(self, tools, force_tool=None):
            return StepResult(text=json.dumps({"name": "submit_diagnosis", "arguments": DIAG}, ensure_ascii=False))

    r = triage(mock.ref_for("eksik_kolon"), mock, mem, Wrapped([]), s)
    assert r.diagnosis["category"] == "kod_hatasi" and r.incident_id


class FakeCompletions:
    def __init__(self, contents):
        self.contents = list(contents)

    def create(self, **kw):
        msg = SimpleNamespace(content=self.contents.pop(0), tool_calls=None,
                              model_dump=lambda **_: {"role": "assistant", "content": "x"})
        return SimpleNamespace(choices=[SimpleNamespace(message=msg)],
                               usage=SimpleNamespace(prompt_tokens=10, completion_tokens=5))


def test_openai_provider_recovers_text_tool_call(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    p = OpenAIProvider("qwen2.5:7b", 100, "http://localhost:1/v1")
    p.client = SimpleNamespace(chat=SimpleNamespace(completions=FakeCompletions([QWEN_TEXT, "Bilmiyorum."])))
    specs = [ToolSpec(n, "", {"type": "object"}) for n in NAMES]
    p.start("sys", "user")

    res = p.step(specs)
    assert [(c.name, c.input) for c in res.tool_calls] == [("get_task_history", {"limit": 5})]
    last = p.messages[-1]
    assert last["tool_calls"][0]["id"] == res.tool_calls[0].id  # tool sonucu geçerli id'ye bağlanır
    p.add_tool_results([(res.tool_calls[0].id, "[]")])
    assert p.messages[-1]["tool_call_id"] == res.tool_calls[0].id

    res2 = p.step(specs)
    assert res2.tool_calls == [] and res2.text == "Bilmiyorum."


def test_evidence_line_numbers_stripped_and_verified(env):  # noqa: F811
    s, mock, mem = env
    ref = mock.ref_for("eksik_kolon")
    real = next(l for l in mock.get_task_log(ref).splitlines() if "UndefinedColumn" in l)
    diag = dict(DIAG, evidence=[f"   35| {real}", "  7|uydurma satır"])
    r = triage(ref, mock, mem, ScriptedProvider([[("submit_diagnosis", diag)]]), s)
    assert r.diagnosis["evidence"] == [real, "uydurma satır"]
    assert "1 kanıt satırı" in r.diagnosis["evidence_note"]  # yalnızca uydurma olan işaretlenir


def test_context_truncation_flagged(env):  # noqa: F811
    from triage_agent.notify import to_markdown

    s, mock, mem = env
    tokens = iter([3900, 1970, 2100])

    class Shrinking(ScriptedProvider):
        def step(self, tools, force_tool=None):
            out = super().step(tools, force_tool)
            out.input_tokens = next(tokens)
            return out

    prov = Shrinking([[("get_task_history", {})], [("search_log", {"pattern": "ERROR"})], [("submit_diagnosis", DIAG)]])
    r = triage(mock.ref_for("eksik_kolon"), mock, mem, prov, s, force=True)
    assert "bağlam penceresi" in r.diagnosis["context_note"]
    assert "bağlam penceresi" in to_markdown(r)


def test_growing_context_not_flagged(env):  # noqa: F811
    s, mock, mem = env
    r = triage(mock.ref_for("eksik_kolon"), mock, mem,
               ScriptedProvider([[("get_task_history", {})], [("submit_diagnosis", DIAG)]]), s, force=True)
    assert "context_note" not in r.diagnosis


def test_multiline_evidence_split_and_each_line_verified(env):  # noqa: F811
    s, mock, mem = env
    ref = mock.ref_for("eksik_kolon")
    log_lines = [l for l in mock.get_task_log(ref).splitlines() if l.strip()]
    real = next(l for l in log_lines if "UndefinedColumn" in l)
    # Gerçek olay: ilk satır logda var, ardından numaralı satırlar ve bir uydurma satır tek metinde.
    blob = f"{log_lines[0]}\n   35| {real}\n36| tamamen uydurma"
    diag = dict(DIAG, evidence=[blob])
    r = triage(ref, mock, mem, ScriptedProvider([[("submit_diagnosis", diag)]]), s, force=True)
    assert r.diagnosis["evidence"] == [log_lines[0], real, "tamamen uydurma"]
    assert "1 kanıt satırı" in r.diagnosis["evidence_note"]
