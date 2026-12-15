"""Agent döngüsü: düşün -> araç çağır -> gözlemle -> ... -> submit_diagnosis."""
from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from typing import Any

from .airflow_client import AirflowLike, TaskRef
from .config import Settings
from .memory import IncidentMemory, extract_error_signature
from .providers import Provider, iter_json_objects
from .tools import SUBMIT_SCHEMA, Toolbox
from .trace import Tracer

SYSTEM_PROMPT = """Sen bir veri mühendisliği ekibinin Airflow hata teşhis asistanısın.
Ortam: Docker üzerinde Apache Airflow; PostgreSQL ve Trino'ya yükleme yapan ETL/ELT DAG'ları;
kaynak sistemlerden ODS'e, ODS'ten DWH'a akan veri; Superset/Power BI raporları bu tablolardan beslenir.

Görevin: hata alan task için KÖK NEDENİ bulmak ve nöbetçi mühendisin hemen uygulayabileceği çözüm adımları önermek.

Çalışma şekli:
1. Sana logun son satırları verildi. Önce oradaki hatayı oku.
2. Eksik bilgi varsa araçları kullan:
   - search_log: logun başındaki SQL, bağlantı, uyarılar için
   - get_task_history: hata yeni mi, aralıklı mı (flaky), süre uzamış mı
   - get_dag_source: task ne yapıyor, hangi tablo/bağlantı
   - search_past_incidents: bu hata daha önce görüldü mü, nasıl çözülmüş
3. Gereksiz araç çağırma; çoğu hata 1-4 araç çağrısıyla teşhis edilir.
4. submit_diagnosis ile bitir.

Kurallar:
- Kanıt (evidence) satırlarını logdan BİREBİR kopyala, uydurma.
- Emin değilsen confidence'ı düşük ver ve root_cause'da belirsizliği yaz.
- Geçici hatalar (bağlantı reddi, ağ, lock timeout) için geçmişte aynı task başarılıysa retry_recommended=true.
  Kod/şema/veri hatalarında yeniden çalıştırmak işe yaramaz: false.
- Çözüm adımları somut olsun: kontrol SQL'i, düzeltilecek dosya/satır, çalıştırılacak komut.
- Asla veri silen/değiştiren bir komutu "hemen çalıştır" diye önerme; önce kontrol sorgusu ver.
- Tüm metinler Türkçe.
"""


@dataclass
class TriageResult:
    ref: TaskRef
    diagnosis: dict[str, Any]
    error_signature: str
    incident_id: int | None = None
    reused_from: int | None = None
    trace: dict[str, Any] = field(default_factory=dict)
    task_info: dict[str, Any] = field(default_factory=dict)


def _initial_message(ref: TaskRef, ti: dict[str, Any], tail: str) -> str:
    info = {
        "dag_id": ref.dag_id, "task_id": ref.task_id, "run_id": ref.run_id, "try_number": ref.try_number,
        "operator": ti.get("operator"), "start_date": ti.get("start_date"), "end_date": ti.get("end_date"),
        "duration_s": ti.get("duration"), "hostname": ti.get("hostname"), "pool": ti.get("pool"),
    }
    return (
        "Hata alan task:\n```json\n" + json.dumps(info, ensure_ascii=False, indent=1, default=str) + "\n```\n\n"
        "Logun son kısmı:\n```\n" + tail + "\n```\n\nTeşhis et."
    )


def _diagnosis_from_text(text: str) -> dict[str, Any] | None:
    """Küçük/yerel modeller bazen aracı çağırmak yerine teşhisi düz metin JSON olarak yazar:
    ya doğrudan teşhis nesnesi ya da {"name": "submit_diagnosis", "arguments": {...}} sarmalayıcısı."""
    if not text or "{" not in text:
        return None
    for obj in iter_json_objects(text):
        if obj.get("name") == "submit_diagnosis" and isinstance(obj.get("arguments"), dict):
            obj = obj["arguments"]
        if "category" in obj and "root_cause" in obj:
            obj.setdefault("severity", "orta")
            obj.setdefault("summary", str(obj["root_cause"])[:150])
            obj.setdefault("evidence", [])
            obj.setdefault("suggested_fix", [])
            obj.setdefault("retry_recommended", False)
            obj.setdefault("confidence", 0.5)
            return obj
    return None


_LINE_NO = re.compile(r"^\s*\d+\| ?")


def _strip_line_number(line: str) -> str:
    """Araçlar log satırlarını '   35| ...' biçiminde numaralandırır; model bu öneki kanıta kopyalayabilir."""
    return _LINE_NO.sub("", line, count=1)


def _validate(diag: dict[str, Any]) -> list[str]:
    missing = [k for k in SUBMIT_SCHEMA["required"] if k not in diag or diag[k] in (None, "", [])]
    return missing


def triage(ref: TaskRef, airflow: AirflowLike, memory: IncidentMemory, provider: Provider, settings: Settings,
           force: bool = False) -> TriageResult:
    settings.ensure_dirs()
    tb = Toolbox(airflow, memory, ref, settings.tool_output_max_chars)
    try:
        ti = airflow.get_task_instance(ref)
    except Exception:
        ti = {}
    signature = extract_error_signature(tb.log())

    # Harness: aynı hata kısa süre önce teşhis edildiyse LLM'e gitme.
    if not force:
        dup = memory.recent_duplicate(ref.dag_id, ref.task_id, signature, settings.dedup_hours)
        if dup:
            diag = json.loads(dup["diagnosis_json"])
            diag["summary"] = "[TEKRAR] " + diag.get("summary", "")
            return TriageResult(ref, diag, signature, reused_from=dup["id"], task_info=ti,
                                trace={"not": f"{settings.dedup_hours} saat içinde aynı hata; #{dup['id']} teşhisi kullanıldı"})

    tracer = Tracer(settings.data_dir / "traces", {"task": ref.key(), "signature": signature})
    provider.start(SYSTEM_PROMPT, _initial_message(ref, ti, tb.log_tail(settings.log_tail_lines)))

    diagnosis: dict[str, Any] | None = None
    max_input_tokens = 0
    context_truncated = False

    def check_context(res) -> None:
        # Geçmiş yalnızca büyür; girdi token sayısı belirgin düşerse model bağlamı sessizce kesmiştir
        # (ör. Ollama'nın varsayılan num_ctx=4096 sınırı). Sistem prompt'u ve log kaybolmuş olabilir.
        nonlocal max_input_tokens, context_truncated
        if res.input_tokens and max_input_tokens and res.input_tokens < max_input_tokens * 0.9:
            if not context_truncated:
                tracer.event("context_truncated", previous=max_input_tokens, now=res.input_tokens)
            context_truncated = True
        max_input_tokens = max(max_input_tokens, res.input_tokens or 0)
    for step in range(1, settings.max_steps + 1):
        last = step == settings.max_steps
        t0 = time.time()
        res = provider.step(tb.specs, force_tool="submit_diagnosis" if last else None)
        tracer.llm(step, res.text, [c.name for c in res.tool_calls], res.input_tokens, res.output_tokens, time.time() - t0)
        check_context(res)

        if not res.tool_calls:  # model araç çağırmadan metinle cevap verdiyse
            parsed = _diagnosis_from_text(res.text)
            if parsed:
                tracer.event("text_diagnosis_fallback", step=step)
                diagnosis = parsed
                break
            provider.add_user_message("Teşhisi submit_diagnosis aracıyla gönder.")
            res = provider.step(tb.specs, force_tool="submit_diagnosis")
            tracer.llm(step, res.text, [c.name for c in res.tool_calls], res.input_tokens, res.output_tokens, 0)
            check_context(res)
            if not res.tool_calls:
                parsed = _diagnosis_from_text(res.text)
                if parsed:
                    diagnosis = parsed
                    break
                provider.add_user_message("Lütfen bir araç çağır ya da submit_diagnosis ile bitir.")
                continue

        results: list[tuple[str, str]] = []
        for call in res.tool_calls:
            if call.name == "submit_diagnosis":
                missing = _validate(call.input)
                if missing and not last:
                    results.append((call.id, f"Eksik alanlar: {missing}. Tamamlayıp tekrar gönder."))
                    continue
                diagnosis = dict(call.input)
                results.append((call.id, "Teşhis alındı."))
                continue
            t1 = time.time()
            out = tb.run(call.name, call.input)
            tracer.tool(step, call.name, call.input, out, time.time() - t1)
            results.append((call.id, out))
        if diagnosis is not None:
            break
        provider.add_tool_results(results)

    if diagnosis is None:
        diagnosis = {
            "category": "bilinmiyor", "severity": "orta", "summary": "Agent adım sınırında teşhis üretemedi.",
            "root_cause": "Otomatik teşhis tamamlanamadı; logu manuel inceleyin.", "evidence": [signature],
            "suggested_fix": ["Task logunu Airflow arayüzünden inceleyin."], "retry_recommended": False, "confidence": 0.0,
        }

    # Kanıt satırları gerçekten logda mı? (halüsinasyon kontrolü)
    full_log = tb.log()
    # Model bazen birden çok satırı tek bir kanıt metni olarak gönderir: satırlara böl, her birini ayrı doğrula.
    diagnosis["evidence"] = [
        _strip_line_number(line)
        for e in diagnosis.get("evidence", []) if isinstance(e, str)
        for line in e.splitlines() if line.strip()
    ]
    verified = [e for e in diagnosis["evidence"] if e and e.strip()[:80] in full_log]
    if len(verified) < len(diagnosis.get("evidence", [])):
        diagnosis["evidence_note"] = f"{len(diagnosis['evidence']) - len(verified)} kanıt satırı logda birebir bulunamadı."

    if context_truncated:
        diagnosis["context_note"] = (
            "Modelin bağlam penceresi doldu, girdi kesildi; teşhis eksik bilgiyle üretilmiş olabilir. "
            "Daha geniş bağlamlı bir model kullanın (Ollama: num_ctx artırılmış model)."
        )
    tracer.event("diagnosis", diagnosis=diagnosis)
    incident_id = memory.save(ref.dag_id, ref.task_id, ref.run_id, ref.try_number, signature, diagnosis)
    tracer.event("end", incident_id=incident_id, **tracer.summary())
    return TriageResult(ref, diagnosis, signature, incident_id=incident_id, trace=tracer.summary(), task_info=ti)
