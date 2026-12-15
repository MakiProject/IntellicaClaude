"""Ortam değişkenlerinden okunan ayarlar (.env dosyası da desteklenir)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _load_dotenv(path: Path) -> None:
    """python-dotenv bağımlılığı olmadan basit .env okuyucu."""
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), _parse_value(val))


def _parse_value(val: str) -> str:
    """Tırnaklı değeri olduğu gibi al; tırnaksız değerde ' #' sonrası satır içi yorumdur."""
    val = val.strip()
    if len(val) >= 2 and val[0] == val[-1] and val[0] in "\"'":
        return val[1:-1]
    for sep in (" #", "\t#"):
        if sep in val:
            val = val.split(sep, 1)[0]
    return val.strip()


_load_dotenv(Path.cwd() / ".env")


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


@dataclass
class Settings:
    # LLM
    llm_provider: str = field(default_factory=lambda: _env("LLM_PROVIDER", "anthropic"))  # anthropic | openai
    llm_model: str = field(default_factory=lambda: _env("LLM_MODEL", "claude-sonnet-5-5"))
    llm_base_url: str = field(default_factory=lambda: _env("LLM_BASE_URL"))  # openai uyumlu uç (Azure, vLLM, Ollama...)
    llm_max_tokens: int = field(default_factory=lambda: int(_env("LLM_MAX_TOKENS", "2000")))

    # Airflow
    airflow_url: str = field(default_factory=lambda: _env("AIRFLOW_URL", "http://localhost:8080"))
    airflow_api_version: str = field(default_factory=lambda: _env("AIRFLOW_API_VERSION", "v1"))  # v1 = Airflow 2.x, v2 = Airflow 3.x
    airflow_user: str = field(default_factory=lambda: _env("AIRFLOW_USER"))
    # Şifre .env'de tutulmaz; triage_agent/secrets.py şifre kasasından okur.
    airflow_verify_ssl: bool = field(default_factory=lambda: _env("AIRFLOW_VERIFY_SSL", "true").lower() == "true")

    # Agent sınırları (harness)
    max_steps: int = field(default_factory=lambda: int(_env("AGENT_MAX_STEPS", "8")))
    log_tail_lines: int = field(default_factory=lambda: int(_env("AGENT_LOG_TAIL_LINES", "80")))
    tool_output_max_chars: int = field(default_factory=lambda: int(_env("AGENT_TOOL_OUTPUT_MAX_CHARS", "6000")))
    dedup_hours: int = field(default_factory=lambda: int(_env("AGENT_DEDUP_HOURS", "6")))

    # Bildirim
    notify_channels: list[str] = field(
        default_factory=lambda: [c.strip() for c in _env("NOTIFY_CHANNELS", "console,file").split(",") if c.strip()]
    )
    teams_webhook_url: str = field(default_factory=lambda: _env("TEAMS_WEBHOOK_URL"))
    slack_webhook_url: str = field(default_factory=lambda: _env("SLACK_WEBHOOK_URL"))

    # Dosyalar
    data_dir: Path = field(default_factory=lambda: Path(_env("TRIAGE_DATA_DIR", "./triage_data")))

    # İzleme (watch) modu
    poll_seconds: int = field(default_factory=lambda: int(_env("WATCH_POLL_SECONDS", "60")))

    def ensure_dirs(self) -> None:
        for sub in ("", "reports", "traces"):
            (self.data_dir / sub).mkdir(parents=True, exist_ok=True)

    @property
    def db_path(self) -> Path:
        return self.data_dir / "incidents.sqlite"
