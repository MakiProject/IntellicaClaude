"""Canlı demo için kasıtlı hata üreten DAG. Airflow'un dags/ klasörüne kopyalayın.

Her task farklı türde bir hata üretir; agent'ın hepsini doğru sınıflandırması beklenir.
Harici bağlantı gerektirmez.
"""
from __future__ import annotations

import random
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


def eksik_kolon():
    import sqlite3

    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE sefer (sefer_id INT, lokomotif_cp_id TEXT, tarih TEXT)")
    print("Executing: SELECT sefer_id, lokomotif_cpids FROM sefer")
    con.execute("SELECT sefer_id, lokomotif_cpids FROM sefer")


def tekrar_eden_anahtar():
    import sqlite3

    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE ariza_kayit (ariza_id INT PRIMARY KEY, ariza_kodu TEXT)")
    con.execute("INSERT INTO ariza_kayit VALUES (48213, 'F-101')")
    print("Gün içinde güncellenen arıza kayıtları ekleniyor...")
    con.execute("INSERT INTO ariza_kayit VALUES (48213, 'F-102')")


def aralikli_baglanti():
    if random.random() < 0.7:
        raise ConnectionRefusedError("[Errno 111] Connection refused: trino-coordinator:8080")
    print("Bağlantı başarılı")


def bozuk_veri():
    satirlar = [{"cpids": "L-68001", "enerji_kwh": "1250.4"}, {"cpids": "L-68002", "enerji_kwh": "N/A"}]
    toplam = sum(float(r["enerji_kwh"]) for r in satirlar)
    print(toplam)


try:  # agent kuruluysa callback'i bağla
    from triage_callback import triage_on_failure
    _cb = {"on_failure_callback": triage_on_failure}
except ImportError:
    _cb = {}

with DAG(
    dag_id="triage_demo",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 0, **_cb},
    tags=["demo", "agent"],
) as dag:
    for fn in (eksik_kolon, tekrar_eden_anahtar, aralikli_baglanti, bozuk_veri):
        PythonOperator(task_id=fn.__name__, python_callable=fn)
