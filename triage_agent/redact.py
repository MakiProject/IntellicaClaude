"""LLM'e gitmeden önce loglardaki gizli bilgileri maskeler (güvenlik katmanı)."""
from __future__ import annotations

import re

_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    # postgresql://user:sifre@host  ->  postgresql://user:***@host
    (re.compile(r"(?P<pre>\b[a-zA-Z][a-zA-Z0-9+.\-]*://[^\s:/@]+:)[^\s@]+(?=@)"), r"\g<pre>***"),
    # password=..., pwd: ..., secret = ..., api_key=..., token=...
    (
        re.compile(
            r"(?i)(?P<key>\b(?:password|passwd|pwd|secret|api[_-]?key|access[_-]?key|token|auth)\b[\"']?\s*[:=]\s*)"
            r"(?P<q>[\"']?)[^\s\"',;}]+"
        ),
        r"\g<key>\g<q>***",
    ),
    # Authorization: Bearer xxx
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9\-._~+/]+=*"), r"\1***"),
    # AWS access key id
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "AKIA****************"),
    # Anthropic / OpenAI tarzı anahtarlar
    (re.compile(r"\bsk-[A-Za-z0-9\-_]{16,}\b"), "sk-***"),
    # e-posta adresleri
    (re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.-]+\b"), "<email>"),
]


def redact(text: str) -> str:
    if not text:
        return text
    for pattern, repl in _PATTERNS:
        text = pattern.sub(repl, text)
    return text
