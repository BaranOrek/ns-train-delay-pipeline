# Assignment 2 - Step by step

Tarihler: bugün **27 Kasım (Cuma)** · deadline **2 Aralık (Çarşamba) 23:59** (rapor Canvas'a + GitHub linki) ·
demo büyük ihtimalle **4 Aralık (Cuma, lab saati)** - PDF'te "4th November" yazıyor, typo gibi görünüyor, teyit et.
Geç teslim: 7 güne kadar -%10, sonrası -%50.

Notlandırma: mimari %15 · pipeline 1 %30 · pipeline 2 %30 · rapor %25.

---

## BÖLÜM A - Docker build sürerken (kod gerektirmez)

### A1. Ekibe / hocaya sorulacaklar (bugünkü lab "Assignment 2 Issues")
- [ ] Demo tarihi ve saati: 4 Aralık mı?
- [ ] 1 batch + 1 stream (önerim) kabul mü? (ödev izin veriyor)
- [ ] Lab'ın container tabanlı Microsoft mimarisini kullanmak yeterli mi, "labdan farklı" bir şey beklentisi var mı?
- [ ] Seçeceğim dataset uygun mu? (lab dataset'i olmamalı)

### A2. Docker Desktop ayarı
- [ ] Settings → Resources → **Memory 8 GB** (şu an ~4 GB; Spark master + 2 worker + driver + Kafka sığmayabilir)
- [ ] Apply & restart. (Build devam ediyorsa bitmesini bekle.)

### A3. Use case ve dataset seç (en kritik karar - bugün bitir)
Kriterler:
- [ ] Lab dataset'i değil (restaurants, gamescore, activity-data, retail, sales, employee, diabetes).
- [ ] **Batch için iki kaynak** (join + temizlik + window rank/aggregation; Lab 8 Ex.1 seviyesinden basit olmasın).
- [ ] **Stream için olay akışı** (zaman damgalı, anahtar alanı olan; window + watermark yapılabilir).
- [ ] Tek bir iş hedefine hizmet etsin (iki pipeline birlikte de olur): örn. "geçmiş trend + canlı durum".
- [ ] Mac'te makul sürede çalışır boyut (batch: birkaç yüz MB'ı geçmesin; stream: saniyede birkaç mesaj yeter).
- [ ] Veri lisansı açık (Kaggle CC0 vb.) ve hassas veri yok (ödevde AI'a gizli veri girme kuralı var).

Yazılı çıktı (rapor Bölüm 1 için taslak):
- [ ] Hedef cümlesi: "Pipeline 1 şunu cevaplar: ..., Pipeline 2 şunu cevaplar: ..."
- [ ] Dataset adı, kaynağı, boyutu, kolonları.

### A4. GCP hazırlığı
- [ ] GCP projesi ve kredi aktif mi kontrol et (50 USD; sadece ders için).
- [ ] Billing açık, şu API'ler etkin: **BigQuery API**, **Cloud Storage**.
- [ ] `gcloud auth login` + `gcloud config set project PROJECT_ID`
- [ ] `.env` oluştur: `cp .env.example .env` → `PROJECT_ID`, `DATA_BUCKET`, `TEMP_BUCKET`, `BQ_DATASET` doldur.
- [ ] `set -a; source .env; set +a; ./scripts/gcp_setup.sh` (bucket'lar + BigQuery dataset)
- [ ] Service account anahtarı: `secrets/README.md` içindeki komutlar → `secrets/gcp-key.json` (git'e girmez).

### A5. Host venv
- [ ] `./scripts/setup_venv.sh && source .venv/bin/activate` (Python 3.11, `kafka-python==3.0.13`)

### A6. Rapor iskeleti (Canvas şablonuna göre, max 7 sayfa; kapak/referans/appendix hariç)
- [ ] 1. Overview of data pipelines (hedef + gereksinimler)
- [ ] 2. Data architecture (diyagram: Microsoft Big Data Architecture eşlemesi - README'deki tablo)
- [ ] 3. Data pipelines (her pipeline için akış şeması + adımlar)
- [ ] 4. Reflection: **en az 1 alternatif tasarım** (örn. Lambda/Kappa veya Spark yerine BigQuery SQL) + güçlü/zayıf yönler; yaşanan zorluklar
- [ ] 5. Bireysel katkılar
- [ ] Technology statement (AI kullanımı; şablon ödev PDF'inde) + AI tool logbook

---

## BÖLÜM B - Altyapıyı doğrula (build bitince)

- [ ] `docker compose build` hatasız bitti (`/tmp/a2build.log` sonunda `exit=0`)
- [ ] `docker compose up -d` → 6 container ayakta (`docker compose ps`)
- [ ] Spark master `http://localhost:8080` açılıyor, **2 worker** görünüyor
- [ ] `./scripts/submit.sh smoke_test.py` → `[versions] ... driver_python=3.x worker_python=3.x` aynı minor, parantez çıktı yazdırıyor
- [ ] Jupyter `http://localhost:8888` (token: `docker logs spark-driver-app`)
- [ ] Kafka: `python producer/kafkaadmin.py create smoke` → topic listesinde görünüyor; sonra `delete smoke`
- [ ] GCS/BigQuery erişimi (anahtar gerçek): `.env` içinde `OUTPUT_TARGET=bigquery` ile smoke test → tabloda sonuç var
- [ ] Sorun çıkarsa: hata çıktısını kaydet (raporda "zorluklar" bölümüne malzeme)

---

## BÖLÜM C - Pipeline 1: Batch (`pipelines/batch_pipeline.py`)

- [ ] Ham dosyaları `data/` altına koy; (isteğe bağlı) GCS `bronze/` klasörüne yükle
- [ ] `read_sources()`: iki kaynağı oku (açık şema)
- [ ] `clean()`: kalite kuralları (Lecture 7: completeness, validity, uniqueness, consistency)
- [ ] `build_enriched_stops()`: kaynakları birleştir (heterojenlik sorunlarını çöz, sonra join)
- [ ] `build_gold_tables()`: window function + aggregation ile iş sorusunu cevapla
- [ ] `OUTPUT_TARGET=local` ile çalıştır, çıktıyı kontrol et
- [ ] `OUTPUT_TARGET=bigquery` ile çalıştır, BigQuery'de tabloyu gör
- [ ] Kural kontrolü: pandas yok · ML yok · lab kodu kopyası yok
- [ ] (opsiyonel +) Great Expectations ile kalite raporu · Medallion katmanları (bronze/silver/gold) GCS'te
- [ ] Rapor için: akış şeması + her adımın girdi/çıktısı + örnek çıktı ekran görüntüsü

## BÖLÜM D - Pipeline 2: Stream (`pipelines/stream_pipeline.py`)

- [ ] Mesaj şemasını belirle (`SCHEMA`, `KEY_COL`, `VALUE_COL`, `EVENT_TS_COL`)
- [ ] Topic oluştur: `python producer/kafkaadmin.py create <topic>`
- [ ] `stream_pipeline.py`'de `TOPIC` ve `aggregate()` doldur (window, slide, watermark)
- [ ] (opsiyonel) `enrich()`: statik referans veriyle stream-static join
- [ ] `--sink console` ile çalıştır, producer ile veri akıt:
      `python producer/producer.py --file data/<dosya> --topic <topic> --rate 5 --timestamp-field <alan>`
- [ ] Çıktı doğru → `--sink bigquery`
- [ ] Her sorgunun **ayrı checkpoint dizini** olduğunu kontrol et (`checkpoint_path()` yapıyor)
- [ ] Batch + stream aynı anda çalışıyor mu (core/bellek yeterli mi)?

## BÖLÜM E - Uçtan uca demo ve görselleştirme

- [ ] Looker Studio: BigQuery tablolarına bağla, iki pipeline'ın sonucunu gösteren dashboard (Lab 6 Live, slayt 19-23)
- [ ] Demo akışı yaz (5-7 dk): mimari → batch çalıştır → stream başlat + producer → dashboard
- [ ] Zamanlama göster: cron veya `submit.sh` ile batch'i tetikle (Lab 8 Live)
- [ ] Demo için **yedek plan**: ekran kaydı + önceden hazır BigQuery sonuçları (Wi-Fi/Docker sorunlarına karşı)
- [ ] Demo öncesi temiz başlangıç testi: `docker compose down -v && docker compose up -d` ile sıfırdan çalışıyor mu

---

## BÖLÜM F - Rapor ve teslim

- [ ] Rapor metni (hedef: 7 sayfa; diyagramlar: mimari + 2 pipeline akışı)
- [ ] Reflection: alternatif tasarım karşılaştırması + zorluklar (Docker belleği, GCP kimlik doğrulama, indirme süreleri vb. gerçek örnekler)
- [ ] Bireysel katkılar
- [ ] **Technology statement** ödev PDF'indeki şablonla doldur (hangi araç, ne için, hangi bölümler, kim doğruladı)
- [ ] Referanslar (dataset kaynağı, Microsoft Big Data Architecture, ders kaynakları; doğrulanmamış kaynak yok)
- [ ] GitHub repo: kod + README + (private ise `IndikaKuma` ekle); `.env` ve `secrets/` repoda **yok**
- [ ] Geliştirme dosyalarını sil: `pipelines/smoke_test.py` (ödev istemiyor, sadece altyapı testi içindi)
- [ ] Repo linkini rapora koy
- [ ] Canvas'a yükle (**2 Aralık 23:59'dan önce**)

## Önerilen takvim

| Gün | Hedef |
|---|---|
| 27 Kas (bugün) | A bölümü: sorular, use case + dataset, GCP kurulumu · B: build bitince altyapı doğrulama |
| 28-29 Kas | C: batch pipeline · D: stream pipeline başlangıcı |
| 30 Kas | D bitir · E: BigQuery + dashboard |
| 1 Aralık | Rapor yazımı + demo provası + temiz başlangıç testi |
| 2 Aralık | Son kontrol, GitHub, Canvas'a yükle (akşam değil, gün içinde) |
| 4 Aralık | Demo (teyit et) |
