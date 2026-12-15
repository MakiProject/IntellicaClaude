"""Teşhisi kanallara gönderir: console, file (markdown rapor), teams, slack."""
from __future__ import annotations

from pathlib import Path

import requests

from .agent import TriageResult
from .config import Settings

_SEV_ICON = {"dusuk": "🟢", "orta": "🟡", "yuksek": "🟠", "kritik": "🔴"}


def to_markdown(r: TriageResult, airflow_url: str = "") -> str:
    d = r.diagnosis
    sev = d.get("severity", "orta")
    lines = [
        f"## {_SEV_ICON.get(sev, '⚪')} Airflow hatası: `{r.ref.dag_id}.{r.ref.task_id}`",
        "",
        f"**Özet:** {d.get('summary', '')}",
        "",
        f"| | |\n|---|---|\n| Kategori | {d.get('category')} |\n| Önem | {sev} |\n"
        f"| Güven | %{round(float(d.get('confidence', 0)) * 100)} |\n"
        f"| Yeniden dene? | {'✅ Evet, geçici hata' if d.get('retry_recommended') else '❌ Hayır, önce düzeltme gerekli'} |\n"
        f"| Run | `{r.ref.run_id}` (deneme {r.ref.try_number}) |",
        "",
        "### Kök neden",
        d.get("root_cause", ""),
        "",
        "### Kanıt (log)",
        "```",
        *d.get("evidence", []),
        "```",
    ]
    if d.get("evidence_note"):
        lines.append(f"_⚠️ {d['evidence_note']}_")
    if d.get("context_note"):
        lines.append(f"_⚠️ {d['context_note']}_")
    lines += ["", "### Önerilen adımlar"]
    lines += [f"{i}. {s}" for i, s in enumerate(d.get("suggested_fix", []), 1)]
    if d.get("similar_incident_ids"):
        lines += ["", f"**Benzer geçmiş olaylar:** {', '.join('#' + str(i) for i in d['similar_incident_ids'])}"]
    foot = []
    if r.incident_id:
        foot.append(f"Olay #{r.incident_id}")
    if r.reused_from:
        foot.append(f"Tekrar eden hata, #{r.reused_from} teşhisi kullanıldı (LLM çağrılmadı)")
    if r.trace.get("trace_id"):
        t = r.trace
        foot.append(f"trace `{t['trace_id']}` · {t['sure_s']} sn · {t['arac_cagrisi']} araç · "
                    f"{t['input_tokens']}+{t['output_tokens']} token")
    if airflow_url and not airflow_url.startswith("mock"):
        foot.append(f"[Airflow'da aç]({airflow_url.rstrip('/')}/dags/{r.ref.dag_id}/grid)")
    lines += ["", "---", "_" + " · ".join(foot) + "_"]
    return "\n".join(lines)


def _teams(url: str, r: TriageResult, md: str) -> None:
    """Teams Adaptive Card (tablo/kod bloğu markdown'ı desteklemediği için ayrı kurulur)."""
    d = r.diagnosis
    sev = d.get("severity", "orta")
    tb = lambda text, **kw: {"type": "TextBlock", "text": text, "wrap": True, **kw}  # noqa: E731
    body = [
        tb(f"{_SEV_ICON.get(sev, '')} Airflow hatası: {r.ref.dag_id}.{r.ref.task_id}", weight="Bolder", size="Medium"),
        tb(d.get("summary", "")),
        {"type": "FactSet", "facts": [
            {"title": "Kategori", "value": str(d.get("category"))},
            {"title": "Önem", "value": sev},
            {"title": "Güven", "value": f"%{round(float(d.get('confidence', 0)) * 100)}"},
            {"title": "Yeniden dene?", "value": "Evet (geçici hata)" if d.get("retry_recommended") else "Hayır"},
            {"title": "Run", "value": f"{r.ref.run_id} (deneme {r.ref.try_number})"},
        ]},
        tb("**Kök neden**"), tb(d.get("root_cause", "")),
        tb("**Kanıt**"), tb("\n\n".join(d.get("evidence", [])), fontType="Monospace", size="Small"),
        tb("**Önerilen adımlar**"),
        tb("\n".join(f"{i}. {s}" for i, s in enumerate(d.get("suggested_fix", []), 1))),
    ]
    if r.reused_from:
        body.append(tb(f"Tekrar eden hata, #{r.reused_from} teşhisi kullanıldı.", isSubtle=True, size="Small"))
    elif r.incident_id:
        body.append(tb(f"Olay #{r.incident_id} · trace {r.trace.get('trace_id', '')}", isSubtle=True, size="Small"))
    payload = {
        "type": "message",
        "attachments": [{
            "contentType": "application/vnd.microsoft.card.adaptive",
            "content": {"$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                        "type": "AdaptiveCard", "version": "1.4", "body": body},
        }],
    }
    requests.post(url, json=payload, timeout=30).raise_for_status()


def _slack(url: str, md: str) -> None:
    requests.post(url, json={"text": md}, timeout=30).raise_for_status()


def send(r: TriageResult, settings: Settings) -> list[str]:
    md = to_markdown(r, settings.airflow_url)
    done = []
    for ch in settings.notify_channels:
        try:
            if ch == "console":
                print("\n" + md + "\n")
            elif ch == "file":
                p: Path = settings.data_dir / "reports" / f"{r.ref.dag_id}__{r.ref.task_id}__{r.incident_id or r.reused_from}.md"
                p.write_text(md, encoding="utf-8")
                done.append(f"file:{p}")
                continue
            elif ch == "teams" and settings.teams_webhook_url:
                _teams(settings.teams_webhook_url, r, md)
            elif ch == "slack" and settings.slack_webhook_url:
                _slack(settings.slack_webhook_url, md)
            else:
                continue
            done.append(ch)
        except Exception as e:  # bildirim hatası teşhisi bozmasın
            print(f"[uyarı] {ch} bildirimi gönderilemedi: {e}")
    return done
