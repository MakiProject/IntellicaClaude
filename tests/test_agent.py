from pathlib import Path

import pytest

from triage_agent.agent import triage
from triage_agent.airflow_client import MockAirflowClient
from triage_agent.config import Settings
from triage_agent.memory import IncidentMemory, extract_error_signature, fingerprint
from triage_agent.notify import to_markdown
from triage_agent.providers.scripted import ScriptedProvider
from triage_agent.redact import redact

DEMO = Path(__file__).resolve().parent.parent / "demo" / "scenarios"

DIAG = {
    "category": "kod_hatasi", "severity": "yuksek",
    "summary": "ods.sefer tablosunda kolon adı değişmiş.",
    "root_cause": "lokomotif_cpids kolonu lokomotif_cp_id olarak yeniden adlandırılmış.",
    "evidence": ["psycopg2.errors.UndefinedColumn: column s.lokomotif_cpids does not exist"],
    "suggested_fix": ["SQL'de kolon adını güncelle"], "retry_recommended": False, "confidence": 0.9,
}


@pytest.fixture
def env(tmp_path):
    s = Settings()
    s.data_dir = tmp_path
    s.ensure_dirs()
    return s, MockAirflowClient(DEMO), IncidentMemory(s.db_path)


def test_redact():
    t = "postgresql://etl_user:Tcdd2026!Gizli@10.20.4.15:5432/dwh password=abc123 Bearer eyJhbGci.x.y mail a.b@firma.com.tr"
    r = redact(t)
    assert "Tcdd2026" not in r and "abc123" not in r and "eyJhbGci" not in r and "a.b@" not in r
    assert "etl_user:***@10.20.4.15" in r


def test_signature_and_fingerprint():
    log = (DEMO / "01_eksik_kolon.log").read_text()
    sig = extract_error_signature(log)
    assert sig.startswith("psycopg2.errors.UndefinedColumn")
    assert fingerprint("Key (id)=(48213) already exists") == fingerprint("Key (id)=(99) already exists")


def test_all_scenarios_signature():
    m = MockAirflowClient(DEMO)
    for sc in m.scenarios.values():
        ref = m.ref_for(sc["name"])
        sig = extract_error_signature(m.get_task_log(ref))
        assert sig, sc["name"]
        print(sc["name"], "->", sig[:100])


def test_agent_loop_tools_and_memory(env):
    s, mock, mem = env
    ref = mock.ref_for("eksik_kolon")
    prov = ScriptedProvider([
        [("get_task_history", {"limit": 5}), ("search_log", {"pattern": "HINT"})],
        [("search_past_incidents", {"query": "UndefinedColumn lokomotif_cpids"})],
        [("submit_diagnosis", DIAG)],
    ])
    r = triage(ref, mock, mem, prov, s)
    assert r.diagnosis["category"] == "kod_hatasi"
    assert r.incident_id == 1
    assert "evidence_note" not in r.diagnosis  # kanıt logda birebir var
    outs = dict(prov.seen_tool_results)
    assert any("lokomotif_cp_id" in v for v in outs.values())
    assert "Teşhis et." in prov.user and "UndefinedColumn" in prov.user
    assert r.trace["arac_cagrisi"] == 3
    md = to_markdown(r)
    assert "Kök neden" in md and "#1" in md

    # Aynı hata tekrar: LLM çağrılmadan önceki teşhis kullanılmalı
    prov2 = ScriptedProvider([])
    r2 = triage(ref, mock, mem, prov2, s)
    assert r2.reused_from == 1 and r2.diagnosis["summary"].startswith("[TEKRAR]")

    # Hafızada arama + insan notu
    mem.add_resolution(1, "Kaynak sistem kolonu yeniden adlandırdı; mapping güncellendi.")
    hits = mem.search("psycopg2.errors.UndefinedColumn: column s.lokomotif_cpids does not exist")
    assert hits and hits[0]["ayni_imza"] and "mapping" in hits[0]["cozum_notu"]


def test_redaction_reaches_llm(env):
    s, mock, mem = env
    prov = ScriptedProvider([[("search_log", {"pattern": "Connection string"})], [("submit_diagnosis", {**DIAG, "evidence": ["uydurma satır"]})]])
    r = triage(mock.ref_for("duplicate_key"), mock, mem, prov, s)
    everything = prov.user + "".join(v for _, v in prov.seen_tool_results)
    assert "Tcdd2026!Gizli" not in everything
    assert "evidence_note" in r.diagnosis  # uydurma kanıt yakalandı


def test_max_steps_forces_submit(env):
    s, mock, mem = env
    s.max_steps = 2
    prov = ScriptedProvider([[("get_dag_source", {})], [("submit_diagnosis", DIAG)]])
    r = triage(mock.ref_for("bellek"), mock, mem, prov, s)
    assert r.diagnosis["summary"] == DIAG["summary"]


def test_tool_errors_do_not_crash(env):
    s, mock, mem = env
    prov = ScriptedProvider([[("search_log", {"pattern": "("}), ("yok_boyle_arac", {})], [("submit_diagnosis", DIAG)]])
    triage(mock.ref_for("trino_baglanti"), mock, mem, prov, s)
    outs = [v for _, v in prov.seen_tool_results]
    assert outs[0].startswith("Geçersiz regex") and outs[1].startswith("Bilinmeyen araç")


def test_teams_card(env, monkeypatch):
    s, mock, mem = env
    sent = {}
    import triage_agent.notify as n

    class R:
        def raise_for_status(self): pass
    monkeypatch.setattr(n.requests, "post", lambda url, json, timeout: sent.update(json) or R())
    s.notify_channels, s.teams_webhook_url = ["teams", "file"], "https://example/webhook"
    r = triage(mock.ref_for("eksik_kolon"), mock, mem, ScriptedProvider([[("submit_diagnosis", DIAG)]]), s)
    done = n.send(r, s)
    assert "teams" in done and any(d.startswith("file:") for d in done)
    body = sent["attachments"][0]["content"]["body"]
    assert body[2]["type"] == "FactSet"


def test_text_json_fallback(env):
    """Yerel modeller teşhisi araç yerine düz metin JSON olarak yazabilir."""
    import json as _j
    from triage_agent.providers import StepResult

    s, mock, mem = env

    class TextOnly(ScriptedProvider):
        def step(self, tools, force_tool=None):
            return StepResult(text="İşte teşhis:\n```json\n" + _j.dumps(DIAG, ensure_ascii=False) + "\n```")

    r = triage(mock.ref_for("eksik_kolon"), mock, mem, TextOnly([]), s)
    assert r.diagnosis["category"] == "kod_hatasi" and r.incident_id


def test_model_never_calls_tools(env):
    from triage_agent.providers import StepResult

    s, mock, mem = env
    s.max_steps = 3

    class Silent(ScriptedProvider):
        def step(self, tools, force_tool=None):
            return StepResult(text="Bilmiyorum.")

    r = triage(mock.ref_for("bellek"), mock, mem, Silent([]), s)
    assert r.diagnosis["category"] == "bilinmiyor"
