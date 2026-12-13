"""Geçmiş olay hafızası (SQLite).

- Her teşhis kaydedilir.
- Hata imzası (fingerprint): hatanın ana satırı; sayılar, tarihler, uuid'ler,
  yollar temizlenerek normalize edilir. Aynı hata tekrar ederse eşleşir.
- Agent `search_past_incidents` aracıyla bu hafızayı sorgular.
- Aynı task + aynı imza kısa süre içinde tekrar ederse LLM çağrılmadan önceki
  teşhis yeniden kullanılır (maliyet ve bildirim gürültüsü azalır).
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

_ERROR_LINE = re.compile(
    r"(?i)(error|exception|traceback|failed|fatal|killed|sigkill|sigterm|timeout|refused|denied|does not exist|violates)"
)
# psycopg2.errors.UniqueViolation: ... / requests.exceptions.ConnectionError: ... / ValueError: ...
# (HINT:, DETAIL: gibi tamamı büyük harf ön ekler hariç)
_EXC_LINE = re.compile(r"^\s*((?:[a-z_]\w*\.)*[A-Z][a-z]\w*)\s*:\s*(.+)$")


def extract_error_signature(log: str) -> str:
    """Logdan en anlamlı hata satırını seçer (genelde traceback'in son satırı)."""
    lines = [l.rstrip() for l in log.splitlines() if l.strip()]
    # Airflow log ön ekini at: [2026-12-13, 03:00:12 UTC] {taskinstance.py:123} ERROR -
    prefix = re.compile(r"^\[[^\]]*\]\s*(\{[^}]*\}\s*)?(\w+\s*-\s*)?")
    clean = [prefix.sub("", l) for l in lines]
    # Traceback satırları Airflow log ön eki taşımaz; istisna satırını orada ara.
    exc = [l.strip() for l in lines if not prefix.match(l) and _EXC_LINE.match(l)]
    if exc:
        return exc[-1].strip()[:400]
    err = [c for c in clean if _ERROR_LINE.search(c)]
    return (err[-1] if err else (clean[-1] if clean else "")).strip()[:400]


def normalize(sig: str) -> str:
    s = sig.lower()
    s = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", s)
    s = re.sub(r"\d{4}-\d{2}-\d{2}[t ]?[\d:.+z]*", "<ts>", s)
    s = re.sub(r"(/[\w.\-]+)+", "<path>", s)
    s = re.sub(r"\b0x[0-9a-f]+\b", "<hex>", s)
    s = re.sub(r"\d+", "<n>", s)
    s = re.sub(r"\s+", " ", s)
    return s.strip()


def fingerprint(sig: str) -> str:
    return hashlib.sha1(normalize(sig).encode()).hexdigest()[:16]


def _tokens(s: str) -> set[str]:
    return {t for t in re.findall(r"[a-zçğıöşü_]{3,}", s.lower())}


class IncidentMemory:
    def __init__(self, db_path: Path):
        self.db = sqlite3.connect(str(db_path))
        self.db.row_factory = sqlite3.Row
        self.db.execute(
            """CREATE TABLE IF NOT EXISTS incidents (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                dag_id TEXT, task_id TEXT, run_id TEXT, try_number INTEGER,
                fingerprint TEXT, error_signature TEXT,
                category TEXT, severity TEXT, summary TEXT,
                root_cause TEXT, suggested_fix TEXT, diagnosis_json TEXT,
                resolution_note TEXT
            )"""
        )
        self.db.execute("CREATE INDEX IF NOT EXISTS ix_fp ON incidents(fingerprint)")
        self.db.commit()

    def save(self, dag_id: str, task_id: str, run_id: str, try_number: int, signature: str, diagnosis: dict[str, Any]) -> int:
        cur = self.db.execute(
            """INSERT INTO incidents(created_at,dag_id,task_id,run_id,try_number,fingerprint,error_signature,
               category,severity,summary,root_cause,suggested_fix,diagnosis_json)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                datetime.now(timezone.utc).isoformat(),
                dag_id, task_id, run_id, try_number,
                fingerprint(signature), signature,
                diagnosis.get("category"), diagnosis.get("severity"), diagnosis.get("summary"),
                diagnosis.get("root_cause"), json.dumps(diagnosis.get("suggested_fix", []), ensure_ascii=False),
                json.dumps(diagnosis, ensure_ascii=False),
            ),
        )
        self.db.commit()
        return int(cur.lastrowid)

    def add_resolution(self, incident_id: int, note: str) -> None:
        """İnsan geri bildirimi: 'gerçek sebep şuydu, şöyle çözdük'. Sonraki teşhislerde kullanılır."""
        self.db.execute("UPDATE incidents SET resolution_note=? WHERE id=?", (note, incident_id))
        self.db.commit()

    def recent_duplicate(self, dag_id: str, task_id: str, signature: str, hours: int) -> dict[str, Any] | None:
        since = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
        row = self.db.execute(
            """SELECT * FROM incidents WHERE dag_id=? AND task_id=? AND fingerprint=? AND created_at>=?
               ORDER BY id DESC LIMIT 1""",
            (dag_id, task_id, fingerprint(signature), since),
        ).fetchone()
        return dict(row) if row else None

    def search(self, query: str, limit: int = 5) -> list[dict[str, Any]]:
        fp = fingerprint(query)
        exact = [dict(r) for r in self.db.execute(
            "SELECT * FROM incidents WHERE fingerprint=? ORDER BY id DESC LIMIT ?", (fp, limit)
        )]
        q = _tokens(normalize(query))
        scored: list[tuple[float, dict[str, Any]]] = []
        for r in self.db.execute("SELECT * FROM incidents ORDER BY id DESC LIMIT 500"):
            d = dict(r)
            if any(e["id"] == d["id"] for e in exact):
                continue
            t = _tokens(normalize(f"{d['error_signature']} {d['summary']} {d['root_cause']}"))
            if not q or not t:
                continue
            score = len(q & t) / len(q | t)
            if score >= 0.15:
                scored.append((score, d))
        scored.sort(key=lambda x: x[0], reverse=True)
        results = exact + [d for _, d in scored]
        return [
            {
                "id": d["id"], "tarih": d["created_at"][:16], "dag_id": d["dag_id"], "task_id": d["task_id"],
                "kategori": d["category"], "hata": d["error_signature"], "ozet": d["summary"],
                "kok_neden": d["root_cause"], "cozum_notu": d["resolution_note"],
                "ayni_imza": d["fingerprint"] == fp,
            }
            for d in results[:limit]
        ]
