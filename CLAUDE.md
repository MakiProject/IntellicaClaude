# Airflow Hata Teşhis Agent'ı

## Proje
Airflow'da hata alan task'ların logunu okuyup kök nedeni, kanıt satırlarını ve çözüm adımlarını
üreten, sonucu Teams/Slack/markdown rapora yazan bir LLM agent'ı. Şirket içi AI eğitimi bitirme projesi.
Ortam: Docker üzerinde Apache Airflow; PostgreSQL ve Trino'ya yükleme yapan DWH DAG'ları.

## Yapı
- `triage_agent/agent.py`: sistem prompt'u ve agent döngüsü (adım sınırı, zorunlu bitiş, kanıt doğrulama)
- `triage_agent/tools.py`: araçlar (hepsi salt okunur) ve `submit_diagnosis` JSON şeması
- `triage_agent/airflow_client.py`: Airflow 2 (/api/v1) ve 3 (/api/v2) REST istemcisi + `MockAirflowClient`
- `triage_agent/memory.py`: SQLite olay hafızası, hata imzası (fingerprint)
- `triage_agent/redact.py`: gizli bilgi maskeleme
- `triage_agent/providers/`: anthropic, openai uyumlu, scripted (test)
- `demo/scenarios/`: Airflow'suz demo için örnek loglar
- `airflow_integration/`: on_failure_callback ve kasıtlı hata üreten demo DAG

## Komutlar
- Test: `pytest -q` (API anahtarı gerektirmez, ScriptedProvider kullanır)
- Demo: `python -m triage_agent demo --scenario hepsi`
- Gerçek Airflow: `python -m triage_agent watch` / `triage --dag .. --run .. --task ..`

## Kurallar (değiştirme)
- Agent Airflow'da HİÇBİR ŞEYİ değiştiremez: retry, clear, state değişikliği, DAG pause yok. Sadece okur ve önerir.
- LLM'e giden her metin `redact()` içinden geçer. Yeni araç eklerken `Toolbox.run` üzerinden çıktı ver.
- Kullanıcıya dönük tüm metinler (prompt, rapor, CLI çıktısı) Türkçe.
- `.env`, şifre, token, gerçek şirket logu repoya commit edilmez. Demo loglarındaki şifreler sahtedir.
- Her değişiklikten sonra `pytest -q` geçmeli; yeni davranış için test ekle.

## Sunucu / Airflow kuralları
- Üretim Airflow'unda: mevcut DAG'lara, connection'lara, değişkenlere, kullanıcılara dokunma.
- Sunucuda dosya yazma, container yeniden başlatma, `docker compose` değişikliği, kullanıcı oluşturma
  gibi her işlem öncesi ne yapacağını söyle ve onay iste.
- Test için yalnızca `triage_demo` DAG'ını kullan; başka DAG tetikleme.
- Airflow API'ye Viewer rolündeki kullanıcıyla bağlan.
