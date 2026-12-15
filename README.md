# Airflow Hata Teşhis Agent'ı

Bir Airflow task'ı hata aldığında logu okuyan, gerekirse task geçmişine, DAG koduna ve geçmiş olaylara bakan,
**kök nedeni ve çözüm adımlarını** çıkarıp Teams/Slack'e ya da rapor dosyasına yazan bir agent.

Gece 03:00'te kırılan bir yükleme için sabah gelen mesaj "task failed" yerine şöyle bir şey olur:

> 🟠 **dwh_daily_load.build_fact_sefer**: `ods.sefer` tablosunda `lokomotif_cpids` kolonu `lokomotif_cp_id` olarak yeniden adlandırılmış.
> Yeniden denemek işe yaramaz. Adımlar: 1) kaynak şemayı kontrol et… 2) SQL'i güncelle…

---

## Hızlı başlangıç (demo, Airflow gerekmez)

Varsayılan ayar API anahtarı istemez; [Ollama](https://ollama.com) ile yerel bir model kullanır:
```bash
ollama pull qwen2.5:7b          # ~4.7 GB, bir kez
```

Ollama'nın varsayılan bağlam penceresi 4096 token'dır ve OpenAI uyumlu uç (`/v1`) istek başına `num_ctx`
kabul etmez. Gerçek loglarda bu sınır aşılınca Ollama sistem prompt'unu ve logu **sessizce keser**.
Bir kez 16K bağlamlı bir kopya oluşturun ve `.env`'de `LLM_MODEL=qwen2.5:7b-16k` kullanın:
```bash
printf 'FROM qwen2.5:7b\nPARAMETER num_ctx 16384\n' > Modelfile
ollama create qwen2.5:7b-16k -f Modelfile
```
Agent bağlamın kesildiğini fark ederse raporda uyarı gösterir.

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                    # Claude API kullanacaksanız Seçenek B'yi açın

python -m triage_agent demo --list                      # senaryoları gör
python -m triage_agent demo --scenario eksik_kolon      # tek senaryo
python -m triage_agent demo --scenario hepsi            # 4 senaryo
python -m triage_agent history                          # hafızadaki olaylar
```

Raporlar `triage_data/reports/`, her çalışmanın adım adım izi `triage_data/traces/` altına yazılır.

| Senaryo | Ne oluyor | Beklenen teşhis |
|---|---|---|
| `eksik_kolon` | Kaynakta kolon adı değişmiş | kod_hatasi, retry ❌ |
| `duplicate_key` | Güncellenen arıza kaydı aynı ID ile tekrar geliyor | veri_kalitesi, upsert önerisi |
| `trino_baglanti` | Trino gece yeniden başlıyor, aralıklı bağlantı reddi | kaynak_sistem, retry ✅ (geçmişte aralıklı) |
| `bellek` | MTBF hesabı tüm tabloyu pandas'a çekiyor, SIGKILL | kaynak_yetersizligi, süre trendi artıyor |

## Gerçek Airflow'a bağlama

`.env` içinde `AIRFLOW_URL` ve `AIRFLOW_USER`'ı ayarlayın (Airflow 3 ise `AIRFLOW_API_VERSION=v2`).
Şifre dosyaya yazılmaz; işletim sisteminin şifre kasasına (Windows Credential Manager) bir kez kaydedilir:

```bash
python -m triage_agent sifre-kaydet   # şifre sorulur, ekranda görünmez
python -m triage_agent sifre-sil      # gerekirse kaldırmak için
```

**İstendiğinde çalıştırma (önerilen)**
```bash
python -m triage_agent son-hatalar --gun 7   # numaralı liste
python -m triage_agent triage --son          # en son hatayı teşhis et
python -m triage_agent triage --sec 3        # listedeki 3. hatayı teşhis et
```

**Sürekli izleme (opsiyonel)**
```bash
python -m triage_agent watch          # her 60 sn yeni failed task'ları yakalar
```

**Belirli bir task**
```bash
python -m triage_agent triage --dag dwh_daily_load --run "scheduled__2026-12-12T03:00:00+00:00" --task build_fact_sefer
```

**Yol 3: on_failure_callback**
Repoyu worker container'ına `/opt/airflow/triage-agent` olarak mount edin, `airflow_integration/triage_callback.py`
dosyasını `dags/` (ya da `plugins/`) altına koyun ve DAG'da `default_args={"on_failure_callback": triage_on_failure}` kullanın.
Canlı demo için `airflow_integration/triage_demo_dag.py` kasıtlı olarak 4 farklı hata üretir.

**Hafızayı besleme (insan geri bildirimi):**
```bash
python -m triage_agent resolve 3 "Kaynak sistem ID'yi güncellemede tekrar gönderiyor; INSERT yerine ON CONFLICT DO UPDATE yapıldı"
```
Aynı imzalı hata tekrar gelirse agent bu notu `search_past_incidents` ile görür.

**Teams:** Kanalda *Workflows → "Post to a channel when a webhook request is received"* ile bir webhook URL'i alın,
`TEAMS_WEBHOOK_URL`'e yazın, `NOTIFY_CHANNELS=console,file,teams` yapın.

---

## Mimari

```
 Airflow REST API (salt okunur)
        │  failed task
        ▼
 ┌─────────────── Harness ────────────────┐
 │ 1. log çek → gizli bilgileri maskele   │
 │ 2. hata imzası → son 6 saatte aynısı?  ├──► evet: eski teşhisi kullan (LLM yok)
 │ 3. Agent döngüsü (en fazla 8 adım)     │
 │    LLM ⇄ araçlar:                      │
 │     • search_log / get_log_section     │
 │     • get_task_history                 │
 │     • get_dag_source                   │
 │     • search_past_incidents (SQLite)   │
 │     • submit_diagnosis (JSON şema)     │
 │ 4. kanıt satırları logda var mı?       │
 │ 5. hafızaya yaz + trace (JSONL)        │
 └────────────────────────────────────────┘
        ▼
 Teams / Slack / Markdown rapor
```

| Dosya | Görev |
|---|---|
| `triage_agent/agent.py` | Sistem prompt'u, agent döngüsü, adım sınırı, doğrulama |
| `triage_agent/tools.py` | Araç tanımları ve şemaları, çıktı kısaltma |
| `triage_agent/airflow_client.py` | Airflow 2/3 REST istemcisi + demo için mock |
| `triage_agent/memory.py` | Olay hafızası, hata imzası (fingerprint), benzerlik araması |
| `triage_agent/redact.py` | Şifre, token, e-posta maskeleme |
| `triage_agent/trace.py` | Adım adım izleme, token/süre ölçümü |
| `triage_agent/providers/` | Claude ve OpenAI uyumlu sağlayıcılar (yerel model dahil) |
| `triage_agent/notify.py` | Markdown rapor, Teams Adaptive Card, Slack |

## Eğitim modülleriyle eşleşme (sunum için)

| Modül | Projede nerede |
|---|---|
| 04 Tool Calling | 6 araç, JSON şemalı; teşhis de bir araç (`submit_diagnosis`) ile yapılandırılmış çıktı olarak alınıyor |
| 05 Memory | SQLite olay hafızası + insan çözüm notları; hata imzasıyla eşleşme |
| 06 AI Agents | Düşün → araç çağır → gözlemle döngüsü; model hangi araca bakacağına kendisi karar veriyor |
| 08 Observability | Her LLM ve araç çağrısı JSONL trace; token, süre, araç sayısı raporun altında |
| 09–10 Prompt & Context Eng. | Logun tamamı yerine son 80 satır + gerektiğinde arama; araç çıktıları kısaltılıyor |
| 13–14 Harness & Loop Eng. | Adım sınırı, son adımda zorunlu teşhis, tekrar eden hata için LLM'i atlama, eksik alan kontrolü, kanıt doğrulama |
| 16 Security | Salt okunur araçlar (agent hiçbir şeyi yeniden çalıştıramaz), şifre işletim sistemi kasasında (dosyada değil), loglarda gizli bilgi maskeleme, yerel model ile verinin dışarı çıkmaması, "önce kontrol sorgusu" kuralı |
| 38 Inference Providers | Sağlayıcı soyutlaması: Claude ↔ OpenAI uyumlu ↔ yerel model |

## Bilinçli tasarım kararları

- **Agent Airflow'da hiçbir şeyi değiştiremez.** Retry önerir ama yapmaz. Otomatik retry kolay eklenir, fakat
  yanlış teşhisle bir yükleme iki kez çalışırsa veri çiftlenebilir; bu karar insanda kalmalı.
- **Şirket verisi:** Loglar maskelenip LLM'e gider. Loglar dışarı çıkmamalıysa `LLM_PROVIDER=openai` +
  `LLM_BASE_URL` ile şirket içindeki bir modele (Ollama/vLLM) bağlanır, kod değişmez.
- **Maliyet:** Tipik teşhis 2–4 LLM çağrısı. Aynı hata tekrar edince LLM çağrılmaz.

## Testler

```bash
pytest -q
```
Testler gerçek LLM yerine sırası önceden yazılmış sahte bir LLM kullanır: döngü, araçlar, maskeleme,
hafıza, tekrar tespiti ve adım sınırı API anahtarı olmadan doğrulanır.

## Sonraki adımlar

- Teams kartına "Yeniden çalıştır" / "Çözüldü" butonları (insan onaylı aksiyon)
- Hafızada embedding tabanlı benzerlik (şu an anahtar kelime + imza)
- Airflow 3 yapılandırılmış loglarının daha iyi ayrıştırılması
- Değerlendirme seti: geçmiş gerçek hatalar + doğru teşhisler → doğruluk ölçümü
