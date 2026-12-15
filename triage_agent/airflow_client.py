"""Airflow REST API istemcisi (salt okunur) + demo için sahte (mock) istemci.

Agent'ın Airflow üzerinde YAZMA yetkisi yoktur: hiçbir metot task'ı yeniden
çalıştırmaz, state değiştirmez. Bu bilinçli bir güvenlik kararıdır.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

import requests


@dataclass
class TaskRef:
    dag_id: str
    run_id: str
    task_id: str
    try_number: int = 1
    map_index: int = -1
    end_date: str = ""

    def key(self) -> str:
        return f"{self.dag_id}/{self.run_id}/{self.task_id}/{self.try_number}"


class AirflowLike(Protocol):
    def list_failed_task_instances(self, since: datetime) -> list[TaskRef]: ...
    def get_task_instance(self, ref: TaskRef) -> dict[str, Any]: ...
    def get_task_log(self, ref: TaskRef) -> str: ...
    def get_task_history(self, ref: TaskRef, limit: int = 10) -> list[dict[str, Any]]: ...
    def get_dag_source(self, dag_id: str) -> str: ...


class AirflowClient:
    """Airflow 2.x (/api/v1, basic auth) ve 3.x (/api/v2, JWT) destekler."""

    def __init__(self, base_url: str, user: str, password: str, api_version: str = "v1", verify_ssl: bool = True):
        api_version = api_version.strip().lower()
        if api_version not in ("v1", "v2"):
            raise ValueError(f"AIRFLOW_API_VERSION 'v1' (Airflow 2.x) ya da 'v2' (Airflow 3.x) olmalı, gelen: {api_version!r}")
        self.base = base_url.rstrip("/")
        self.api_version = api_version
        self.api = f"{self.base}/api/{api_version}"
        self.s = requests.Session()
        self.s.verify = verify_ssl
        self.s.headers["Accept"] = "application/json"
        if api_version == "v1":
            self.s.auth = (user, password)
        else:
            resp = self.s.post(f"{self.base}/auth/token", json={"username": user, "password": password}, timeout=30)
            resp.raise_for_status()
            self.s.headers["Authorization"] = f"Bearer {resp.json()['access_token']}"

    def _get(self, path: str, **params: Any) -> Any:
        r = self.s.get(f"{self.api}{path}", params=params, timeout=60)
        r.raise_for_status()
        return r.json()

    # ---- okuma metotları ----
    def list_failed_task_instances(self, since: datetime) -> list[TaskRef]:
        """Belirtilen tarihten sonra fail olan task'lar, en yeni önce."""
        rows: list[dict[str, Any]] = []
        offset, page = 0, 100
        while offset < 1000:
            data = self._get(
                "/dags/~/dagRuns/~/taskInstances",
                state="failed",
                end_date_gte=since.astimezone(timezone.utc).isoformat(),
                limit=page,
                offset=offset,
            )
            batch = data.get("task_instances", [])
            rows.extend(batch)
            if len(batch) < page:
                break
            offset += page
        refs = [
            TaskRef(
                dag_id=ti["dag_id"],
                run_id=ti.get("dag_run_id") or ti.get("run_id"),
                task_id=ti["task_id"],
                try_number=max(int(ti.get("try_number") or 1), 1),
                map_index=int(ti.get("map_index", -1)),
                end_date=ti.get("end_date") or "",
            )
            for ti in rows
        ]
        refs.sort(key=lambda r: r.end_date, reverse=True)
        return refs

    def get_task_instance(self, ref: TaskRef) -> dict[str, Any]:
        return self._get(f"/dags/{ref.dag_id}/dagRuns/{ref.run_id}/taskInstances/{ref.task_id}")

    def get_task_log(self, ref: TaskRef) -> str:
        url = f"{self.api}/dags/{ref.dag_id}/dagRuns/{ref.run_id}/taskInstances/{ref.task_id}/logs/{ref.try_number}"
        params: dict[str, Any] = {"full_content": "true"}
        if ref.map_index >= 0:
            params["map_index"] = ref.map_index
        r = self.s.get(url, params=params, headers={"Accept": "text/plain"}, timeout=60)
        if r.status_code == 406 or "application/json" in r.headers.get("Content-Type", ""):
            r = self.s.get(url, params=params, timeout=60)
            r.raise_for_status()
            content = r.json().get("content", "")
            if isinstance(content, list):  # Airflow 3 yapılandırılmış log
                return "\n".join(c.get("event", str(c)) if isinstance(c, dict) else str(c) for c in content)
            return str(content)
        r.raise_for_status()
        return r.text

    def get_task_history(self, ref: TaskRef, limit: int = 10) -> list[dict[str, Any]]:
        data = self._get(f"/dags/{ref.dag_id}/dagRuns/~/taskInstances", limit=200)
        rows = [ti for ti in data.get("task_instances", []) if ti["task_id"] == ref.task_id]
        rows.sort(key=lambda t: t.get("start_date") or "", reverse=True)
        return [
            {
                "run_id": t.get("dag_run_id") or t.get("run_id"),
                "state": t.get("state"),
                "start_date": t.get("start_date"),
                "duration_s": t.get("duration"),
                "try_number": t.get("try_number"),
            }
            for t in rows[:limit]
        ]

    def get_dag_source(self, dag_id: str) -> str:
        if self.api_version == "v1":
            token = self._get(f"/dags/{dag_id}")["file_token"]
            r = self.s.get(f"{self.api}/dagSources/{token}", headers={"Accept": "text/plain"}, timeout=60)
            r.raise_for_status()
            return r.text
        return self._get(f"/dagSources/{dag_id}").get("content", "")


class MockAirflowClient:
    """demo/scenarios/*.json dosyalarından okuyan sahte Airflow. Sunum için."""

    def __init__(self, scenarios_dir: Path):
        self.scenarios: dict[str, dict[str, Any]] = {}
        for f in sorted(Path(scenarios_dir).glob("*.json")):
            sc = json.loads(f.read_text(encoding="utf-8"))
            sc["_dir"] = f.parent
            self.scenarios[sc["task"]["dag_id"] + "/" + sc["task"]["task_id"]] = sc

    def _sc(self, ref: TaskRef) -> dict[str, Any]:
        return self.scenarios[f"{ref.dag_id}/{ref.task_id}"]

    def ref_for(self, name: str) -> TaskRef:
        for sc in self.scenarios.values():
            if sc["name"] == name:
                t = sc["task"]
                return TaskRef(t["dag_id"], t["run_id"], t["task_id"], t.get("try_number", 1))
        raise KeyError(f"Senaryo bulunamadı: {name}. Mevcut: {[s['name'] for s in self.scenarios.values()]}")

    def list_failed_task_instances(self, since: datetime) -> list[TaskRef]:
        refs = [
            TaskRef(s["task"]["dag_id"], s["task"]["run_id"], s["task"]["task_id"], s["task"].get("try_number", 1),
                    end_date=s["task"].get("end_date", ""))
            for s in self.scenarios.values()
        ]
        refs.sort(key=lambda r: r.end_date, reverse=True)
        return refs

    def get_task_instance(self, ref: TaskRef) -> dict[str, Any]:
        return self._sc(ref)["task"]

    def get_task_log(self, ref: TaskRef) -> str:
        sc = self._sc(ref)
        return (sc["_dir"] / sc["log_file"]).read_text(encoding="utf-8")

    def get_task_history(self, ref: TaskRef, limit: int = 10) -> list[dict[str, Any]]:
        return self._sc(ref).get("history", [])[:limit]

    def get_dag_source(self, dag_id: str) -> str:
        for sc in self.scenarios.values():
            if sc["task"]["dag_id"] == dag_id and sc.get("dag_source_file"):
                return (sc["_dir"] / sc["dag_source_file"]).read_text(encoding="utf-8")
        return "# DAG kaynağı bulunamadı"
