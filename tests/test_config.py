import pytest

from triage_agent import config
from triage_agent.airflow_client import AirflowClient


def test_dotenv_inline_comment_stripped(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text(
        "AIRFLOW_API_VERSION=v1            # Airflow 2.x: v1   |   Airflow 3.x: v2\n"
        "NOTIFY_CHANNELS=console,file\t# yorum\n"
        "WEBHOOK=\"http://x/a#b\"  \n"
        "URL_FRAG=http://x/a#b\n",
        encoding="utf-8",
    )
    for k in ("AIRFLOW_API_VERSION", "NOTIFY_CHANNELS", "WEBHOOK", "URL_FRAG"):
        monkeypatch.delenv(k, raising=False)
    config._load_dotenv(env)
    import os
    assert os.environ["AIRFLOW_API_VERSION"] == "v1"
    assert os.environ["NOTIFY_CHANNELS"] == "console,file"
    assert os.environ["WEBHOOK"] == "http://x/a#b"   # tırnaklı değerde # korunur
    assert os.environ["URL_FRAG"] == "http://x/a#b"  # boşluksuz # yorum değil


def test_unknown_api_version_rejected_without_request(monkeypatch):
    def no_network(*a, **k):
        raise AssertionError("ağ isteği yapılmamalı")
    monkeypatch.setattr("requests.Session.request", no_network)
    with pytest.raises(ValueError):
        AirflowClient("http://x:8080", "u", "p", api_version="v1  # yorum")


def test_v1_uses_basic_auth_no_post(monkeypatch):
    def no_network(*a, **k):
        raise AssertionError("v1 kurulumunda POST /auth/token yapılmamalı")
    monkeypatch.setattr("requests.Session.request", no_network)
    c = AirflowClient("http://x:8080/", "u", "p", api_version=" V1 ")
    assert c.api == "http://x:8080/api/v1" and c.s.auth == ("u", "p")
