"""Airflow şifresini açık metin tutmadan almak.

Sıra:
1. AIRFLOW_PASSWORD ortam değişkeni (CI vb. için; .env'ye YAZMAYIN)
2. İşletim sisteminin şifre kasası (Windows Credential Manager / macOS Keychain / Linux Secret Service)
3. Hiçbiri yoksa terminalden sorulur (ekranda görünmez) ve istenirse kasaya kaydedilir.
"""
from __future__ import annotations

import getpass
import os
import sys
from urllib.parse import urlparse

SERVICE = "airflow-triage-agent"


def _account(user: str, url: str) -> str:
    return f"{user}@{urlparse(url).netloc or url}"


def _keyring():
    try:
        import keyring

        return keyring
    except ImportError:
        return None


def save_password(user: str, url: str, password: str | None = None) -> None:
    kr = _keyring()
    if kr is None:
        sys.exit("keyring paketi yüklü değil: pip install keyring")
    pw = password or getpass.getpass(f"{_account(user, url)} için Airflow şifresi: ")
    kr.set_password(SERVICE, _account(user, url), pw)
    print(f"Şifre işletim sisteminin şifre kasasına kaydedildi ({SERVICE} / {_account(user, url)}).")


def delete_password(user: str, url: str) -> None:
    kr = _keyring()
    if kr is None:
        return
    try:
        kr.delete_password(SERVICE, _account(user, url))
        print("Kayıtlı şifre silindi.")
    except Exception:
        print("Kayıtlı şifre bulunamadı.")


def get_password(user: str, url: str) -> str:
    env = os.environ.get("AIRFLOW_PASSWORD")
    if env:
        return env
    kr = _keyring()
    if kr is not None:
        try:
            pw = kr.get_password(SERVICE, _account(user, url))
        except Exception:
            pw = None
        if pw:
            return pw
    if not sys.stdin.isatty():
        sys.exit("Airflow şifresi bulunamadı. Önce: python -m triage_agent sifre-kaydet")
    pw = getpass.getpass(f"{_account(user, url)} için Airflow şifresi (görünmez): ")
    if kr is not None and input("Şifre kasasına kaydedilsin mi? [e/H] ").strip().lower() in ("e", "evet", "y"):
        kr.set_password(SERVICE, _account(user, url), pw)
    return pw
