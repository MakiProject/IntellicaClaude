"""Agent'ın kullanabildiği araçlar. Hepsi SALT OKUNUR.

Her araç çıktısı: (1) gizli bilgiler maskelenir, (2) uzunluk sınırlanır.
Böylece LLM'e hem güvenli hem de context'i doldurmayan veri gider.
"""
from __future__ import annotations

import json
import re
from typing import Any, Callable

from .airflow_client import AirflowLike, TaskRef
from .memory import IncidentMemory
from .providers import ToolSpec
from .redact import redact

CATEGORIES = [
    "kod_hatasi",          # Python/SQL hatası, yanlış kolon/tablo adı, syntax
    "veri_kalitesi",       # duplicate key, null, tip uyuşmazlığı, beklenmeyen veri
    "kaynak_sistem",       # kaynak DB / API / dosya erişilemez, bağlantı reddedildi
    "kaynak_yetersizligi", # bellek (OOM, SIGKILL), disk, Trino memory limit
    "yetki",               # permission denied, kimlik doğrulama
    "zaman_asimi",         # timeout, lock bekleme, uzun süren sorgu
    "upstream_bagimlilik", # beklenen veri / upstream task / sensor
    "altyapi",             # worker, scheduler, docker, ağ, Airflow'un kendisi
    "bilinmiyor",
]

SUBMIT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "category": {"type": "string", "enum": CATEGORIES},
        "severity": {"type": "string", "enum": ["dusuk", "orta", "yuksek", "kritik"],
                     "description": "Rapor/iş etkisine göre. Günlük ana yükleme kırıldıysa yüksek/kritik."},
        "summary": {"type": "string", "description": "Tek cümlelik Türkçe özet."},
        "root_cause": {"type": "string", "description": "Kök nedenin açıklaması (2-4 cümle)."},
        "evidence": {"type": "array", "items": {"type": "string"},
                     "description": "Teşhisi destekleyen, logdan BİREBİR alınmış 1-4 satır."},
        "suggested_fix": {"type": "array", "items": {"type": "string"},
                          "description": "Sıralı, uygulanabilir çözüm adımları (SQL/komut içerebilir)."},
        "retry_recommended": {"type": "boolean",
                              "description": "Hiçbir şey değiştirmeden yeniden çalıştırmak muhtemelen başarılı olur mu? (geçici hata ise true)"},
        "confidence": {"type": "number", "minimum": 0, "maximum": 1},
        "similar_incident_ids": {"type": "array", "items": {"type": "integer"},
                                 "description": "Hafızada bulunan benzer olayların id'leri."},
    },
    "required": ["category", "severity", "summary", "root_cause", "evidence", "suggested_fix",
                 "retry_recommended", "confidence"],
}


class Toolbox:
    def __init__(self, airflow: AirflowLike, memory: IncidentMemory, ref: TaskRef, max_chars: int = 6000):
        self.airflow = airflow
        self.memory = memory
        self.ref = ref
        self.max_chars = max_chars
        self._log_cache: dict[int, str] = {}
        self.specs: list[ToolSpec] = [
            ToolSpec(
                "search_log",
                "Hata alan task'ın logunda regex ile arama yapar; eşleşen satırları çevresiyle birlikte döndürür. "
                "Logun başında bağlantı bilgisi, SQL metni veya ilk uyarılar gibi kuyrukta görünmeyen kısımları bulmak için kullan.",
                {"type": "object", "properties": {
                    "pattern": {"type": "string", "description": "Python regex, büyük/küçük harf duyarsız"},
                    "context_lines": {"type": "integer", "default": 3},
                    "try_number": {"type": "integer", "description": "Varsayılan: hatalı deneme. Önceki denemelere bakmak için."},
                }, "required": ["pattern"]},
            ),
            ToolSpec(
                "get_log_section",
                "Logun belirli bir satır aralığını döndürür (1 tabanlı).",
                {"type": "object", "properties": {
                    "start_line": {"type": "integer"}, "end_line": {"type": "integer"},
                    "try_number": {"type": "integer"},
                }, "required": ["start_line", "end_line"]},
            ),
            ToolSpec(
                "get_task_history",
                "Aynı task'ın son çalışmalarının durumlarını ve sürelerini getirir. Hata yeni mi, aralıklı mı, "
                "süre anormal mi uzamış anlamak için kullan.",
                {"type": "object", "properties": {"limit": {"type": "integer", "default": 10}}},
            ),
            ToolSpec(
                "get_dag_source",
                "DAG'ın Python kaynak kodunu getirir. Task'ın ne yaptığını, hangi bağlantıyı/SQL'i kullandığını görmek için.",
                {"type": "object", "properties": {}},
            ),
            ToolSpec(
                "search_past_incidents",
                "Daha önce teşhis edilmiş benzer hataları hafızada arar. Varsa insanların yazdığı çözüm notlarını da döndürür.",
                {"type": "object", "properties": {"query": {"type": "string", "description": "Hata mesajı veya anahtar kelimeler"}},
                 "required": ["query"]},
            ),
            ToolSpec(
                "submit_diagnosis",
                "Teşhisi bitirir. Yeterli kanıt toplayınca MUTLAKA bununla bitir.",
                SUBMIT_SCHEMA,
            ),
        ]
        self._impl: dict[str, Callable[[dict[str, Any]], Any]] = {
            "search_log": self._search_log,
            "get_log_section": self._get_log_section,
            "get_task_history": lambda a: self.airflow.get_task_history(self.ref, int(a.get("limit", 10))),
            "get_dag_source": lambda a: self.airflow.get_dag_source(self.ref.dag_id),
            "search_past_incidents": lambda a: self.memory.search(a["query"]),
        }

    # ---- log yardımcıları ----
    def log(self, try_number: int | None = None) -> str:
        n = try_number or self.ref.try_number
        if n not in self._log_cache:
            ref = TaskRef(self.ref.dag_id, self.ref.run_id, self.ref.task_id, n, self.ref.map_index)
            try:
                text = self.airflow.get_task_log(ref)
            except Exception:
                if try_number is not None or n <= 1:
                    raise
                # Bazı Airflow sürümlerinde callback'teki try_number bir fazladır.
                self.ref.try_number = n - 1
                return self.log()
            self._log_cache[n] = redact(text)
        return self._log_cache[n]

    def log_tail(self, lines: int) -> str:
        all_lines = self.log().splitlines()
        start = max(len(all_lines) - lines, 0)
        numbered = [f"{i + 1:>5}| {l}" for i, l in enumerate(all_lines[start:], start=start)]
        head = f"(Log toplam {len(all_lines)} satır; son {len(numbered)} satır gösteriliyor)\n"
        return head + "\n".join(numbered)

    def _search_log(self, a: dict[str, Any]) -> str:
        lines = self.log(a.get("try_number")).splitlines()
        ctx = int(a.get("context_lines", 3))
        try:
            rx = re.compile(a["pattern"], re.IGNORECASE)
        except re.error as e:
            return f"Geçersiz regex: {e}"
        hits = [i for i, l in enumerate(lines) if rx.search(l)]
        if not hits:
            return "Eşleşme yok."
        out, shown = [], set()
        for h in hits[:15]:
            for i in range(max(h - ctx, 0), min(h + ctx + 1, len(lines))):
                if i not in shown:
                    shown.add(i)
                    out.append(f"{i + 1:>5}| {lines[i]}")
            out.append("  ...")
        return f"{len(hits)} eşleşme\n" + "\n".join(out)

    def _get_log_section(self, a: dict[str, Any]) -> str:
        lines = self.log(a.get("try_number")).splitlines()
        s, e = max(int(a["start_line"]), 1), min(int(a["end_line"]), len(lines))
        return "\n".join(f"{i:>5}| {lines[i - 1]}" for i in range(s, e + 1)) or "Aralık boş."

    # ---- dağıtıcı ----
    def run(self, name: str, args: dict[str, Any]) -> str:
        fn = self._impl.get(name)
        if fn is None:
            return f"Bilinmeyen araç: {name}"
        try:
            result = fn(args)
        except Exception as e:  # araç hatası agent'a geri bildirilir, döngü kırılmaz
            return f"Araç hatası ({type(e).__name__}): {e}"
        text = result if isinstance(result, str) else json.dumps(result, ensure_ascii=False, indent=1, default=str)
        text = redact(text)
        if len(text) > self.max_chars:
            text = text[: self.max_chars] + f"\n... [kısaltıldı, toplam {len(text)} karakter]"
        return text
