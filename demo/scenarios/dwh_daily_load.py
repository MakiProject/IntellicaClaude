"""Demo DAG kaynağı (mock Airflow'un get_dag_source aracı bunu döndürür)."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

default_args = {"owner": "dwh", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="dwh_daily_load",
    start_date=datetime(2026, 1, 1),
    schedule="0 3 * * *",
    catchup=False,
    default_args=default_args,
    tags=["dwh", "tcdd"],
) as dag:

    extract_dcs = SQLExecuteQueryOperator(
        task_id="extract_dcs_cebd",
        conn_id="trino_dwh",
        sql="sql/ods/extract_dcs_cebd.sql",
    )

    load_ods_ariza = SQLExecuteQueryOperator(
        task_id="load_ods_ariza_kayit",
        conn_id="postgres_dwh",
        sql="sql/ods/load_ods_ariza_kayit.sql",
    )

    build_fact_sefer = SQLExecuteQueryOperator(
        task_id="build_fact_sefer",
        conn_id="postgres_dwh",
        sql="""
            INSERT INTO dwh.fact_sefer (sefer_id, lokomotif_id, tarih, mesafe_km, enerji_kwh)
            SELECT s.sefer_id, s.lokomotif_id, s.tarih, s.mesafe_km, e.enerji_kwh
            FROM ods.sefer s
            LEFT JOIN ods.dcs_cebd_gunluk e
              ON e.cpids = s.lokomotif_cpids AND e.tarih = s.tarih
            WHERE s.tarih = '{{ ds }}';
        """,
    )

    def _calc_mtbf(**ctx):
        import pandas as pd
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook("postgres_dwh")
        # Tüm arıza geçmişi belleğe alınıyor
        df = hook.get_pandas_df("SELECT * FROM dwh.fact_ariza")
        mtbf = df.groupby("lokomotif_id").apply(lambda g: g["calisma_saati"].sum() / max(len(g), 1))
        hook.insert_rows("dwh.agg_mtbf", list(mtbf.reset_index().itertuples(index=False)), replace=True)

    calc_mtbf = PythonOperator(task_id="calc_mtbf", python_callable=_calc_mtbf)

    extract_dcs >> load_ods_ariza >> build_fact_sefer >> calc_mtbf
