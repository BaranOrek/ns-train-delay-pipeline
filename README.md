# DE Assignment 2 - playground

Lab 6-9 altyapısından türetilmiş başlangıç noktası (Microsoft Big Data Architecture, container tabanlı).
Altyapı hazır; **dataset, iki pipeline'ın iş mantığı ve producer sana ait kısım.**

```
Kaynak dosyalar/API ──► producer.py ──► Kafka ──► stream_pipeline.py ─┐
                                                                      ├─► BigQuery ──► Looker Studio
CSV / GCS (bronze) ───────────────────► batch_pipeline.py ────────────┘     (OUTPUT_TARGET=bigquery)
                                         (Spark cluster: master + 2 worker, Docker Compose)
```

## Veri (NS tren verisi)

Kaynak: [Rijden de Treinen open data](https://www.rijdendetreinen.nl/en/open-data) (stations: CC0; kaynak olarak
Rijden de Treinen belirtilmeli).

| Veri | Dosya | Boyut | İçerik |
|---|---|---|---|
| Services | `services-2025-10.csv` | ~282 MB, ~1,95 milyon satır | Her satır bir istasyon durağı: planlı varış/kalkış, gecikme (dk), iptal |
| Disruptions | `disruptions-2025.csv` | ~2 MB, ~6.700 satır | NS'in duyurduğu arızalar: neden, etkilenen hat ve istasyonlar, başlangıç/bitiş |
| Stations | `stations-2023-09.csv` | ~63 KB, ~590 satır | Hollanda ve yurt dışı istasyonları: kod, tip, enlem/boylam |

Üç yerde aynı klasör yapısı kullanılır (`services/`, `disruptions/`, `stations/`), böylece pipeline hangisinden okuduğunu bilmez:

| Yer | Yol | Ne zaman |
|---|---|---|
| Tam veri (yerel) | `data/raw/` (git'e girmez) | Geliştirme. `./scripts/download_data.sh` ile iner |
| Küçük örnek | `data/sample/` (~1 MB, repoda) | Repoyu klonlayan biri indirme yapmadan denesin. `./scripts/make_sample.sh` üretir |
| GCS bronze | `gs://<DATA_BUCKET>/bronze/` | Final çalıştırma ve demo |

Pipeline'ın nereden okuyacağı `.env` içindeki `INPUT_BASE` ile seçilir (`.env.example`'da üç seçenek yazılı).
`common.py`'deki `input_path('services', 'services-2025-10.csv')` yolu bu tabandan üretir.

Stations için uluslararası dosya seçildi: `services` içinde yurt dışı duraklar da var (ör. Nürnberg) ve yalnızca
Hollanda'yı kapsayan dosyada bu duraklar eşleşmez.

## Klasör yapısı

| Yol | Ne | Kaynak |
|---|---|---|
| `docker-compose.yml` | Spark master + 2 worker + driver/Jupyter + Kafka | `lab6/deployment`, laptop için uyarlandı |
| `deployment/` | Spark ve Jupyter Dockerfile'ları, connector jar'ları | `lab6/deployment`, **birebir** |
| `pipelines/common.py` | Spark session, gs:// ayarı, BigQuery/GCS/local yazma | Lab7_4, Lab7_5, Lab9_3'ten damıtıldı |
| `pipelines/smoke_test.py` | Dataset gerektirmeyen altyapı testi. **Sadece geliştirme için; ödev istemiyor, teslimden önce sil** | yeni |
| `pipelines/batch_pipeline.py` | **Pipeline 1 (batch).** Bronze -> silver (açık şemalar, veri kalitesi kuralları, DQ raporu) -> gold (join'ler, istasyon/gün KPI'ları, günlük en kötü 5 istasyon, arıza nedenine göre gecikme etkisi) | yeni |
| `pipelines/stream_pipeline.py` | **Pipeline 2 iskeleti (TODO'lar)** | yeni |
| `producer/` | Dosyayı Kafka'ya "canlı" akıtan producer, topic admin, consumer | `lab9/kafka-*`, sabit IP/Windows yolu temizlendi |
| `scripts/submit.sh` | Pipeline'ı cluster'a gönderir (`spark-submit`) | Lab 8 Live |
| `scripts/gcp_setup.sh` | Bucket + BigQuery dataset oluşturur | yeni |
| `cicd/` | VM'e job gönderen / Dataproc aç-çalıştır-sil Cloud Build dosyaları | `lab8`, **birebir** (yollar aşağıda) |
| `secrets/` | GCP service-account anahtarı (git'e girmez) | |

## Sabitlenmiş versiyonlar

Spark'ın tamamı container'da koşar; bu makinede **Java yok**, bu yüzden host'a PySpark kurulmaz.
Host'ta sadece Kafka araçları için küçük bir venv var.

| Bileşen | Versiyon | Nerede sabit |
|---|---|---|
| Host Python | **3.11** (makinenin varsayılan `python3`'ü pyenv 3.9.13, onu kullanma) | `scripts/setup_venv.sh` kontrol eder |
| Host paketleri | `kafka-python==3.0.13`, `pip==26.3` | `requirements.txt`, `producer/requirements.txt` |
| Spark + Jupyter (driver) | `quay.io/jupyter/all-spark-notebook:spark-4.2.0` | `deployment/jupyter-all-spark-notebook-gcp/Dockerfile` |
| Spark (master/worker) | `apache/spark:4.2.0` | `deployment/apache-spark-python3.13/Dockerfile` |
| Worker Python | `python:3.13.17-bookworm` | aynı Dockerfile |
| Worker paketleri | `scikit-learn==1.9.1`, `pandas==3.1.1`, `pyarrow==26.0.1` | `deployment/apache-spark-python3.13/requirements.txt` |
| Kafka | `apache/kafka:4.4.0` | `docker-compose.yml` |
| Connector'lar | BigQuery `0.43.1`, GCS `hadoop3-2.2.31`, Kafka `spark-sql-kafka-0-10_2.13:4.2.0` | jupyter Dockerfile (`spark-defaults.conf`) |

Dört image etiketinin de kayıt defterlerinde var olduğunu kontrol ettim; `kafka-python==3.0.13` import ve
sözdizimi seviyesinde doğrulandı (gerçek Kafka broker'ına karşı denenmedi).

**PySpark'ın kuralı:** driver ve worker'ın Python minor versiyonu aynı olmalı. `smoke_test.py` ikisini de yazdırıp
farklıysa hata verir. Eşleşmezse en olası sebep Jupyter image'ının Python'ı ile worker'ın 3.13'ü arasındaki farktır.
Notebook içinde `pip install great-expectations[spark]` gibi sonradan kurulan paketler sabit değil; kullanırsan
versiyonunu yazıp `requirements`'a not düş.

## Kurulum (laptop)

```bash
./scripts/setup_venv.sh && source .venv/bin/activate     # host venv (Python 3.11)
open -a Docker                    # Docker Desktop kapalıysa aç; daemon hazır olana kadar bekle
cp .env.example .env              # PROJECT_ID, bucket adları vb. doldur
# 1) GCP kaynakları + anahtar (secrets/README.md'deki komutlar)
set -a; source .env; set +a; ./scripts/gcp_setup.sh
# 2) Altyapıyı kaldır (ilk build uzun sürer)
docker compose build && docker compose up -d
# 3) Test: dataset'siz smoke test
./scripts/submit.sh smoke_test.py
```

Arayüzler: Jupyter `http://localhost:8888` (token: `docker logs spark-driver-app`), Spark master `:8080`,
worker'lar `:8081` `:8082`, çalışan job `:4040`.

`OUTPUT_TARGET=local` ile GCP'ye hiç dokunmadan geliştir (sonuç `data/out/` altına parquet). Mantık oturunca `bigquery`'ye geç.

## Çalışma sırası

1. Dataset'leri `data/` altına koy (container'da `/home/jovyan/data`).
2. `batch_pipeline.py` içindeki TODO 1-4'ü doldur. Önce `OUTPUT_TARGET=local`, sonra `bigquery`.
3. `stream_pipeline.py` için: `SCHEMA`, `TOPIC`, `aggregate()` TODO'larını doldur, sonra:
   ```bash
   python producer/kafkaadmin.py create events
   ./scripts/submit.sh stream_pipeline.py --sink console          # bir terminalde
   python producer/producer.py --file data/events.csv --topic events --rate 5 --timestamp-field event_ts_ms
   ```
4. Çıktıyı BigQuery'ye bağla, Looker Studio'dan dashboard yap (Lab 6 Live, slayt 19-23).

## Lab'dan hangi kalıp nerede (referans: `../lab-repo-DE2026/`)

| İhtiyaç | Bak |
|---|---|
| BigQuery oku/yaz | `lab7/Lab7_4.ipynb` |
| GCS oku/yaz | `lab7/Lab7_5.ipynb` |
| Window function, join | `lab8/AdvancedDF.ipynb`, `lab8/Advanced_DF_EX1.ipynb` |
| Kafka source + from_json + window | `lab9/Lab9_Ex1_v3.ipynb` |
| Watermark, stream-static join | `lab9/Lab9_7.ipynb`, `Lab9_8.ipynb` |
| foreachBatch -> BigQuery | `lab9/Lab9_3.ipynb` |
| Veri kalitesi (Great Expectations) | `lab9/Lab9_Ex3_GX.ipynb` |

## Kurallar (ödev + lab'dan)

- Lab dataset'leri yasak (restaurants, gamescore, activity-data, retail, sales, employee, diabetes...).
- Spark kodu kendin yazdığın olmalı; lab notebook'larını olduğu gibi kullanma.
- Pandas kullanma, ML gerekmiyor; saf Spark DataFrame / SQL.
- Her stream sorgusu için **ayrı checkpoint dizini** (`checkpoint_path()` bunu yapar).
- Aynı anda batch + stream çalıştırırken core'lar yeter: 2 worker x 2 core = 4 core; stream job 1, batch job 2 core tutar.
  Açık notebook session'larını `spark.stop()` ile kapat.

## Bilinen noktalar

- **Test edilmedi:** compose dosyası sözdizimi olarak doğrulandı (`docker compose config`) ve Python dosyaları derleniyor,
  ama imajlar build edilip cluster'da çalıştırılmadı (yazarken Docker daemon kapalıydı). İlk `docker compose build` ve `smoke_test.py` çalıştırmasında çıkan
  hataları düzeltmek gerekebilir.
- **GCP kimlik doğrulaması** lab'da VM'in service account'u ile oluyordu; burada `secrets/gcp-key.json` kullanılıyor.
  GCS/BigQuery erişimi ilk gerçek testte doğrulanmalı.
- `cicd/job-submit-vm-cicd.yaml` hâlâ `./lab8/submit_job_example/data_pipeline.py` yolunu kullanıyor; kullanacaksan
  `./pipelines/batch_pipeline.py` olarak güncelle ve `--project_id/--temp_bucket` argümanları yerine `.env`'deki ortam
  değişkenlerini kullandığını unutma. Dataproc'ta ise `common.py`'nin `spark://spark-master:7077` ayarı yerine
  `SPARK_MASTER=yarn` verilmeli (Dataproc'ta master adresi ayarlanmaz, bkz. Lab 7 Live slayt 8).
- Docker imajları GCP'ye ihtiyaç duymadan build olur ama connector paketleri (`spark.jars.packages`) ilk çalıştırmada
  internetten iner.
