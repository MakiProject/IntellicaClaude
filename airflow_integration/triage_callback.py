"""Airflow on_failure_callback entegrasyonu (izleme/watch moduna alternatif).

Kullanım (DAG dosyasında):
    from triage_callback import triage_on_failure
    default_args = {"on_failure_callback": triage_on_failure, ...}

Callback agent'ı ayrı bir süreçte başlatır; böylece LLM çağrısı worker'ı
bekletmez ve agent hata alsa bile DAG etkilenmez.

Gereksinim: bu repo worker container'ında erişilebilir olmalı (ör. /opt/airflow/triage-agent
olarak mount edin) ve ortam değişkenleri (.env) orada tanımlı olmalı.
"""
from __future__ import annotations

import os
import subprocess
import sys

AGENT_DIR = os.environ.get("TRIAGE_AGENT_DIR", "/opt/airflow/triage-agent")


def triage_on_failure(context) -> None:
    ti = context["task_instance"]
    cmd = [
        sys.executable, "-m", "triage_agent", "triage",
        "--dag", ti.dag_id, "--run", ti.run_id, "--task", ti.task_id,
        # Airflow sürümüne göre try_number bir fazla gelebilir; agent log bulamazsa bir öncekini dener.
        "--try", str(max(int(ti.try_number), 1)),
        "--map-index", str(getattr(ti, "map_index", -1)),
    ]
    try:
        subprocess.Popen(
            cmd, cwd=AGENT_DIR, start_new_session=True,
            stdout=open(os.path.join(AGENT_DIR, "triage_data", "callback.log"), "a"), stderr=subprocess.STDOUT,
        )
    except Exception as e:  # callback asla DAG'ı bozmamalı
        print(f"[triage] agent başlatılamadı: {e}")
