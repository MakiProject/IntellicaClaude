from pathlib import Path

import pytest

import triage_agent.__main__ as cli
import triage_agent.credentials as cred
from triage_agent.airflow_client import MockAirflowClient
from triage_agent.providers.scripted import ScriptedProvider
from tests.test_agent import DIAG

DEMO = Path(__file__).resolve().parent.parent / "demo" / "scenarios"


class FakeKeyring:
    def __init__(self): self.store = {}
    def set_password(self, s, a, p): self.store[(s, a)] = p
    def get_password(self, s, a): return self.store.get((s, a))
    def delete_password(self, s, a): del self.store[(s, a)]


def test_password_from_keyring_not_env(monkeypatch):
    kr = FakeKeyring()
    monkeypatch.setattr(cred, "_keyring", lambda: kr)
    monkeypatch.delenv("AIRFLOW_PASSWORD", raising=False)
    cred.save_password("mustafa", "http://10.0.0.5:8080", "gizli")
    assert kr.store[("airflow-triage-agent", "mustafa@10.0.0.5:8080")] == "gizli"
    assert cred.get_password("mustafa", "http://10.0.0.5:8080") == "gizli"
    monkeypatch.setenv("AIRFLOW_PASSWORD", "env-sifre")
    assert cred.get_password("mustafa", "http://10.0.0.5:8080") == "env-sifre"


def test_no_password_non_interactive(monkeypatch):
    monkeypatch.setattr(cred, "_keyring", lambda: FakeKeyring())
    monkeypatch.delenv("AIRFLOW_PASSWORD", raising=False)
    monkeypatch.setattr(cred.sys.stdin, "isatty", lambda: False)
    with pytest.raises(SystemExit):
        cred.get_password("mustafa", "http://x:8080")


def test_recent_and_pick(monkeypatch, tmp_path, capsys):
    mock = MockAirflowClient(DEMO)
    monkeypatch.setenv("TRIAGE_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("AIRFLOW_USER", "mustafa")
    monkeypatch.setenv("NOTIFY_CHANNELS", "file")
    monkeypatch.setattr(cli, "_real_airflow", lambda s: mock)
    monkeypatch.setattr(cli, "_provider", lambda s: ScriptedProvider([[("submit_diagnosis", DIAG)]]))
    cli.main(["son-hatalar", "--gun", "7"])
    out = capsys.readouterr().out
    lines = [l for l in out.splitlines() if l.strip()[:2].rstrip(".").isdigit()]
    assert len(lines) == 4 and "calc_mtbf" in lines[0]  # en yeni önce
    cli.main(["triage", "--sec", "2"])
    out = capsys.readouterr().out
    assert "build_fact_sefer" in out
    assert list((tmp_path / "reports").glob("*.md"))
