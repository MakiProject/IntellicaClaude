"""Komut satırı.

  python -m triage_agent demo --list
  python -m triage_agent demo --scenario eksik_tablo
  python -m triage_agent sifre-kaydet          # Airflow şifresini işletim sisteminin kasasına kaydet
  python -m triage_agent son-hatalar --gun 7   # son fail olan task'ları numaralı listele
  python -m triage_agent triage --son          # en son hatayı teşhis et
  python -m triage_agent triage --sec 3        # listedeki 3. hatayı teşhis et
  python -m triage_agent triage --dag DAG --run RUN_ID --task TASK [--try 2]
  python -m triage_agent watch                 # sürekli izleme (opsiyonel)
  python -m triage_agent resolve 12 "Kaynak tabloya kolon eklenmişti, mapping güncellendi"
  python -m triage_agent history
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .agent import triage
from .airflow_client import AirflowClient, MockAirflowClient, TaskRef
from .config import Settings
from .credentials import delete_password, get_password, save_password
from .memory import IncidentMemory
from .notify import send
from .providers import make_provider

DEMO_DIR = Path(__file__).resolve().parent.parent / "demo" / "scenarios"


def _provider(s: Settings):
    import os

    key = {"anthropic": "ANTHROPIC_API_KEY", "openai": "OPENAI_API_KEY"}.get(s.llm_provider)
    if key and not os.environ.get(key):
        sys.exit(f"{key} tanımlı değil. .env dosyasına ekleyin (bkz. .env.example).")
    return make_provider(s.llm_provider, s.llm_model, s.llm_max_tokens, s.llm_base_url)


def _require_user(s: Settings) -> None:
    if not s.airflow_user:
        sys.exit("AIRFLOW_USER tanımlı değil. .env dosyasına kullanıcı adınızı yazın.")


def _real_airflow(s: Settings) -> AirflowClient:
    _require_user(s)
    pw = get_password(s.airflow_user, s.airflow_url)
    return AirflowClient(s.airflow_url, s.airflow_user, pw, s.airflow_api_version, s.airflow_verify_ssl)


def _failed(af: AirflowClient, days: int) -> list[TaskRef]:
    return af.list_failed_task_instances(datetime.now(timezone.utc) - timedelta(days=days))


def cmd_save_pw(a, s: Settings) -> None:
    _require_user(s)
    save_password(s.airflow_user, s.airflow_url)


def cmd_delete_pw(a, s: Settings) -> None:
    _require_user(s)
    delete_password(s.airflow_user, s.airflow_url)


def cmd_recent(a, s: Settings) -> None:
    refs = _failed(_real_airflow(s), a.gun)
    if not refs:
        print(f"Son {a.gun} günde fail olan task yok.")
        return
    print(f"Son {a.gun} günde fail olan task'lar (en yeni önce):")
    for i, r in enumerate(refs, 1):
        print(f"  {i:>3}. {r.end_date[:16].replace('T', ' ')}  {r.dag_id}.{r.task_id}  (deneme {r.try_number})  {r.run_id}")
    print("\nTeşhis için: python -m triage_agent triage --sec <numara>")


def cmd_demo(a, s: Settings) -> None:
    mock = MockAirflowClient(DEMO_DIR)
    if a.list or not a.scenario:
        print("Senaryolar:")
        for sc in mock.scenarios.values():
            print(f"  {sc['name']:<22} {sc['description']}")
        return
    s.airflow_url = "mock://demo"
    names = [sc["name"] for sc in mock.scenarios.values()] if a.scenario == "hepsi" else [a.scenario]
    mem = IncidentMemory(s.db_path)
    for n in names:
        print(f"▶ Senaryo: {n}")
        r = triage(mock.ref_for(n), mock, mem, _provider(s), s, force=a.force)
        send(r, s)


def cmd_triage(a, s: Settings) -> None:
    s.ensure_dirs()
    provider = _provider(s)  # anahtar/model ayarı eksikse Airflow'a bağlanmadan önce dur
    af = _real_airflow(s)
    if a.son or a.sec:
        refs = _failed(af, a.gun)
        idx = 1 if a.son else a.sec
        if not refs or idx > len(refs):
            sys.exit(f"Son {a.gun} günde {idx}. sırada hata yok. Listeyi görmek için: son-hatalar --gun {a.gun}")
        ref = refs[idx - 1]
    elif a.dag and a.run and a.task:
        ref = TaskRef(a.dag, a.run, a.task, a.try_number, a.map_index)
    else:
        sys.exit("--son, --sec N ya da --dag/--run/--task verin.")
    print(f"▶ Teşhis: {ref.dag_id}.{ref.task_id} ({ref.run_id}, deneme {ref.try_number})")
    r = triage(ref, af, IncidentMemory(s.db_path), provider, s, force=a.force)
    send(r, s)


def cmd_watch(a, s: Settings) -> None:
    s.ensure_dirs()
    af = _real_airflow(s)
    mem = IncidentMemory(s.db_path)
    seen: set[str] = set()
    since = datetime.now(timezone.utc) - timedelta(minutes=a.lookback_minutes)
    print(f"İzleniyor: {s.airflow_url} (her {s.poll_seconds} sn). Durdurmak için Ctrl+C.")
    while True:
        try:
            for ref in af.list_failed_task_instances(since):
                if ref.key() in seen:
                    continue
                seen.add(ref.key())
                print(f"✖ Hata yakalandı: {ref.key()}")
                try:
                    send(triage(ref, af, mem, _provider(s), s), s)
                except Exception as e:
                    print(f"[hata] teşhis başarısız: {e}")
            since = datetime.now(timezone.utc) - timedelta(minutes=10)
        except Exception as e:
            print(f"[hata] Airflow'a ulaşılamadı: {e}")
        time.sleep(s.poll_seconds)


def cmd_resolve(a, s: Settings) -> None:
    s.ensure_dirs()
    IncidentMemory(s.db_path).add_resolution(a.incident_id, a.note)
    print(f"#{a.incident_id} için çözüm notu kaydedildi. Benzer hatalarda agent bu notu görecek.")


def cmd_history(a, s: Settings) -> None:
    s.ensure_dirs()
    mem = IncidentMemory(s.db_path)
    rows = mem.db.execute(
        "SELECT id, created_at, dag_id, task_id, category, severity, summary, resolution_note FROM incidents ORDER BY id DESC LIMIT ?",
        (a.limit,),
    ).fetchall()
    for r in rows:
        note = f"  ✔ {r['resolution_note']}" if r["resolution_note"] else ""
        print(f"#{r['id']:<4} {r['created_at'][:16]}  {r['dag_id']}.{r['task_id']}  [{r['category']}/{r['severity']}]  {r['summary']}{note}")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="triage_agent", description="Airflow hata teşhis agent'ı")
    sub = p.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("demo", help="Airflow olmadan örnek senaryolarla çalıştır")
    d.add_argument("--scenario", help="senaryo adı veya 'hepsi'")
    d.add_argument("--list", action="store_true")
    d.add_argument("--force", action="store_true", help="tekrar eden hata kontrolünü atla")
    d.set_defaults(fn=cmd_demo)

    t = sub.add_parser("triage", help="Tek bir hatalı task'ı teşhis et")
    t.add_argument("--son", action="store_true", help="en son fail olan task")
    t.add_argument("--sec", type=int, help="son-hatalar listesindeki numara")
    t.add_argument("--gun", type=int, default=7, help="--son/--sec için kaç gün geriye bakılsın")
    t.add_argument("--dag")
    t.add_argument("--run")
    t.add_argument("--task")
    t.add_argument("--try", dest="try_number", type=int, default=1)
    t.add_argument("--map-index", type=int, default=-1)
    t.add_argument("--force", action="store_true")
    t.set_defaults(fn=cmd_triage)

    sh = sub.add_parser("son-hatalar", help="Son günlerde fail olan task'ları listele")
    sh.add_argument("--gun", type=int, default=7)
    sh.set_defaults(fn=cmd_recent)

    sk = sub.add_parser("sifre-kaydet", help="Airflow şifresini işletim sisteminin şifre kasasına kaydet")
    sk.set_defaults(fn=cmd_save_pw)
    ss = sub.add_parser("sifre-sil", help="Kayıtlı Airflow şifresini sil")
    ss.set_defaults(fn=cmd_delete_pw)

    w = sub.add_parser("watch", help="Airflow'u izle, yeni hataları otomatik teşhis et")
    w.add_argument("--lookback-minutes", type=int, default=30)
    w.set_defaults(fn=cmd_watch)

    r = sub.add_parser("resolve", help="Bir olaya insan çözüm notu ekle (hafızayı besler)")
    r.add_argument("incident_id", type=int)
    r.add_argument("note")
    r.set_defaults(fn=cmd_resolve)

    h = sub.add_parser("history", help="Son teşhisleri listele")
    h.add_argument("--limit", type=int, default=20)
    h.set_defaults(fn=cmd_history)

    for stream in (sys.stdout, sys.stderr):  # Windows konsolunda emoji/Türkçe karakter hatasını önle
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    a = p.parse_args(argv)
    s = Settings()
    s.ensure_dirs()
    try:
        a.fn(a, s)
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()
