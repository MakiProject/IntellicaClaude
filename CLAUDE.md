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
- Şifre kaydetme (bir kez): `python -m triage_agent sifre-kaydet`
- Gerçek Airflow, istendiğinde: `son-hatalar --gun 7`, `triage --son`, `triage --sec N`

## Kurallar (değiştirme)
- Agent Airflow'da HİÇBİR ŞEYİ değiştiremez: retry, clear, state değişikliği, DAG pause yok. Sadece okur ve önerir.
- LLM'e giden her metin `redact()` içinden geçer. Yeni araç eklerken `Toolbox.run` üzerinden çıktı ver.
- Kullanıcıya dönük tüm metinler (prompt, rapor, CLI çıktısı) Türkçe.
- `.env`, şifre, token, gerçek şirket logu repoya commit edilmez. Demo loglarındaki şifreler sahtedir.
- Her değişiklikten sonra `pytest -q` geçmeli; yeni davranış için test ekle.

## Sunucu / Airflow kuralları
- Hedef Airflow, şirket içi sunucunun bir kopyası (üretim değil). Agent kullanıcının bilgisayarında
  çalışır ve bu Airflow'un API'sine kullanıcının KENDİ hesabıyla bağlanır; ayrı kullanıcı oluşturma.
- Airflow şifresi asla .env'ye, koda, loga ya da commit'e yazılmaz; yalnızca `credentials.py` üzerinden
  işletim sisteminin şifre kasasından okunur. Şifreyi kullanıcıya sordurma, ekrana yazdırma.
- Airflow'a YAZMA yapan hiçbir API çağrısı ekleme ya da gönderme (POST/PATCH/DELETE; token alma hariç).
- Mevcut DAG'lara, connection'lara, değişkenlere dokunma, mevcut DAG tetikleme.
- `triage_demo` DAG'ını sunucuya koymak ya da tetiklemek gerekirse önce ne yapacağını söyle ve onay iste.
- Agent sürekli çalışmaz; kullanıcı istediğinde komutla çalıştırılır.
