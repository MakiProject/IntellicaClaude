"""Observability: agent'ın her adımı JSONL olarak kaydedilir.

Sunumda "agent ne düşündü, hangi aracı çağırdı, kaç token harcadı" sorusunun cevabı.
"""
from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class Tracer:
    def __init__(self, traces_dir: Path, meta: dict[str, Any]):
        self.trace_id = datetime.now().strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6]
        self.path = traces_dir / f"{self.trace_id}.jsonl"
        self.t0 = time.time()
        self.input_tokens = 0
        self.output_tokens = 0
        self.tool_calls = 0
        self.event("start", **meta)

    def event(self, kind: str, **data: Any) -> None:
        rec = {"ts": datetime.now(timezone.utc).isoformat(), "elapsed_s": round(time.time() - self.t0, 2), "kind": kind, **data}
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")

    def llm(self, step: int, text: str, calls: list[str], in_tok: int, out_tok: int, latency: float) -> None:
        self.input_tokens += in_tok
        self.output_tokens += out_tok
        self.event("llm", step=step, text=text[:500], tool_calls=calls, input_tokens=in_tok,
                   output_tokens=out_tok, latency_s=round(latency, 2))

    def tool(self, step: int, name: str, args: dict[str, Any], output: str, latency: float) -> None:
        self.tool_calls += 1
        self.event("tool", step=step, name=name, args=args, output_chars=len(output),
                   output_preview=output[:300], latency_s=round(latency, 3))

    def summary(self) -> dict[str, Any]:
        return {
            "trace_id": self.trace_id,
            "sure_s": round(time.time() - self.t0, 1),
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "arac_cagrisi": self.tool_calls,
        }
