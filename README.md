# HowToUnjam

Gerçek zamanlı büyük veri tabanlı adaptif trafik sinyal kontrol sistemi (Yazılım Geliştirme-I, 2. Proje). Ankara, Çankaya'da **Hoşdere Caddesi** üzerindeki üç ardışık sinyalli kavşak (`K1`, `K2`, `K3`) SUMO ile simüle edilir. Kavşak verileri TraCI üzerinden Apache Kafka'ya aktarılır, Spark Structured Streaming ile 5 saniyelik pencerelerde işlenerek göstergelere dönüştürülür, ayrı bir karar servisi eşik ve hysteresis kurallarıyla uygun sinyal planını seçer ve seçim TraCI üzerinden çevrim başında SUMO'ya geri uygulanır (kapalı çevrim).

## Sistem Mimarisi

```mermaid
flowchart LR
  OSM["OpenStreetMap<br/>Hoşdere Cd."] --> NET["SUMO Ağı<br/>net.final.net.xml"]
  NET --> SUMO["SUMO + TraCI"]
  SUMO --> BR["Köprü Servisi<br/>bridge/main.py"]
  BR -- traffic.raw --> K[("Apache Kafka")]
  K --> SP["Spark Structured Streaming<br/>5 sn pencere"]
  SP -- traffic.indicators --> K
  SP --> CH[("ClickHouse")]
  K -- traffic.indicators --> DS["Karar Servisi<br/>eşik + hysteresis"]
  DS -- control.commands --> K
  K -- control.commands --> BR
  BR -- "setProgram (çevrim başında)" --> SUMO
  BR -- control.events --> K
  K -- control.events --> ES["events-sink"]
  ES --> CH
  CH --> GF["Grafana"]
```

* Analiz katmanı (`spark/`) ve kontrol katmanı (`decision/`) birbirinden ayrıdır; kontrol kararları Spark içinde uygulanmaz.
* Kafka topic adları, portlar, pencere süreleri ve eşikler `.env` ve YAML yapılandırma dosyalarından okunur.
* Mesaj şemaları için: [docs/message_contract.md](docs/message_contract.md).

## Seçilen Konum, Harita ve Senaryolar

* **Konum:** Ankara, Çankaya — Hoşdere Caddesi üzerinde batıdan doğuya üç bağlantılı kavşak (`K1–K2` \~107 m, `K2–K3` \~294 m).
* **Harita verisi:** © OpenStreetMap katkıda bulunanları (ODbL). Ham çıkarım `sumo/osm_bbox.osm.xml`, üretilen SUMO ağı `sumo/net.final.net.xml` dosyasındadır (`bash sumo/build_net.sh` ile yeniden üretilebilir).
* **Kavşak eşlemesi (`sumo/tls_map.yaml`):** Her kavşakta çevrim süresi **90 sn** olup yaklaşmalar `g1` (ana cadde) ve `g2` (yan sokak) olarak iki gruba ayrılmıştır (`K1` ve `K2`: 9 bağlantı, `K3`: 12 bağlantı).
* **Trafik talebi (`sumo/demand.yaml`):** Tekrarlanabilir sentetik akışlarla üretilir ve sabit rota dosyaları (`sumo/routes/S1–S3.rou.xml`) iki kontrol modunda ortak kullanılır.

| Senaryo | Tür | Trafik Kurgusu (0–1200 sn talep penceresi) |
| :--- | :--- | :--- |
| **Normal trafik** | Normal trafik (baz) | Ana cadde doğu `350`, batı `300`; yan sokaklar `K1: 80`, `K2: 60`, `K3: 80` araç/saat |
| **Ana yönde artış** | Ana yönde talep artışı | 300–900. sn arasında doğu yönü `350 → 900` araç/saat, diğer akışlar baz seviyede |
| **Yan sokak yoğunluğu** | Yan sokak bozulması | 400–900. sn arasında üç yan sokakta eşzamanlı artış (`K1: 80→500`, `K2: 60→400`, `K3: 80→500` araç/saat) |

## Sinyal Programları ve Eşik Kontrol Mantığı

Her kavşakta 90 saniyelik sabit çevrim süresine sahip üç sinyal programı tanımlıdır (`sumo/tls_programs.add.xml`):

* `fixed`: Sabit zamanlı referans planı.
* `prio_g1`: Ana cadde (`g1`) yaklaşmalarına uzatılmış yeşil süre.
* `prio_g2`: Yan sokak (`g2`) yaklaşmalarına uzatılmış yeşil süre.

Karar servisi (`decision/`) `traffic.indicators` akışını izler ve yapılandırılabilir parametrelerle (`decision/config.yaml`) karar üretir:

* **Hysteresis eşikleri:** Ortalama kuyruk `high_in = 5.0` değerini aştığında ilgili grup yüksek yoğunluğa geçer; `high_out = 2.5` altına inene kadar yüksek durumu korunur (`mid_in = 3.0`).
* **Ardışık pencere doğrulaması:** Yüksek yoğunluk `n_windows = 2` ardışık 5 sn'lik pencerede sürdüğünde ve karşı grup baskın değilse (`dominance = 0.5`) öncelik planı seçilir.
* **Normal plana dönüş:** `release_windows = 4` ardışık pencerede öncelik gereksinimi kalktığında (`release_dominance = 0.8`) `fixed` programa dönülür.
* **Kararlılık ve güvenlik:** Kavşak başına iki plan değişikliği arası en az `min_interval_s = 90` simülasyon saniyesi beklenir. `bridge/main.py` gelen komutu aktif yeşil/sarı fazı kesmemek için yalnızca bir sonraki **çevrim başında (`phase == 0` geçişi)** uygular.

## Gereksinimler ve Teknoloji Yığını

| Bileşen | Sürüm / Etiket |
| :--- | :--- |
| Python | 3.11 |
| SUMO (`traci`, `sumolib`) | 1.29.0 |
| Docker Desktop | Compose v2 (WSL2, önerilen ≥ 6 GB RAM) |
| Apache Kafka | `apache/kafka:3.8.0` |
| Apache Spark | `spark-sql-kafka-0-10_2.12:3.5.3` (`spark/Dockerfile`) |
| ClickHouse | `clickhouse/clickhouse-server:24.8.6` |
| Grafana | `grafana/grafana:11.3.0` (`grafana-clickhouse-datasource`) |

## Kurulum ve Çalıştırma

### 1. Ortam hazırlığı

Önce [SUMO 1.29.0](https://sumo.dlr.de) kurun. `sumo` komutu `PATH` üzerinde olmalı ve `SUMO_HOME` ortam değişkeni SUMO kurulum klasörünü göstermelidir (`sumo --version` ile kontrol edin). `pip install -r requirements.txt` yalnızca `traci` ve `sumolib` kütüphanelerini kurar, simülatörü kurmaz.

```bash
# Python sanal ortamı (host üzerinden analiz, test veya bridge çalıştırmak için)
py -3.11 -m venv .venv
source .venv/Scripts/activate        # PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Ortam değişkenlerini kopyala (Grafana şifresi için .env içinde GRAFANA_ADMIN_PASSWORD belirlenebilir)
cp .env.example .env                 # CMD/PowerShell: copy .env.example .env
```

### 2. Tüm altyapıyı tek komutla başlatma

```bash
docker compose --env-file .env -f infra/docker-compose.yml up -d --build
```

Bu komut `kafka`, `kafka-init`, `clickhouse`, `spark`, `events-sink`, `decision` ve `grafana` servislerini ayağa kaldırır.

* **Grafana:** `http://localhost:3000`. Giriş bilgisi için [Grafana Provisioning ve Erişim](#grafana-provisioning-ve-erişim) bölümüne bakın.

### 3. Tek bir canlı adaptif koşu çalıştırma (Docker içinde `bridge`)

```bash
docker compose --env-file .env -f infra/docker-compose.yml --profile sim run --rm bridge \
  --scenario S2 --mode adaptive --seed 1 --speed 1
```

**Grafana görünümü (tüm zaman dilimleri, 23.12 22:01 – 24.12 04:04):**

![Grafana paneli, tüm zaman dilimleri](docs/img/05_grafana_tum_zaman.png)

**Temiz kurulum:** Depo klonlanıp boş veri volume’larıyla kurulduğunda servisler tek Docker Compose komutuyla başlamış, adaptif koşu çalışmış ve Grafana paneli veriyle dolmuştur; klonlama sorun oluşturmamaktadır.

### 4. Tüm deney matrisini çalıştırma (3 senaryo × 2 mod × 5 seed = 30 koşu)

```bash
# Sabit zamanlı referans koşuları (Kafka gerekmez)
MODE=fixed bash experiments/run_all.sh

# Canlı adaptif koşular (Docker altyapısı açık olmalı; Docker bridge için BRIDGE=docker eklenebilir)
MODE=adaptive SPEED=1 bash experiments/run_all.sh

# Tablo ve grafikleri yeniden üret (çıktılar: docs/results/)
python -m experiments.analyze
```

Her koşu `results/<senaryo>_<mod>_seed<n>/` altına `tripinfo.xml`, `queue.xml`, `summary.xml` ve adaptif modda `control_events.jsonl` yazar. `SKIP_DONE=1` varsayılanı sayesinde yarıda kalan toplu koşular kaldığı yerden devam eder.

### 5. Testler

```bash
pytest decision -q                                       # Karar mantığı ve servis birim testleri
python -m experiments.loopback --scenarios S1 --seeds 1  # Kafka'sız hızlı kapalı çevrim duman testi
```

### Akış İşleme ve Spark İşi

`spark/indicators_job.py`, Kafka'daki `traffic.raw` topic'ini Spark Structured Streaming ile tüketir. Mesajlar `ts_produced_ms` alanından UTC event-time değerine çevrilir; `run_id`, senaryo, kavşak ve grup bazında 5 saniyelik pencerelerde kuyruk, bekleme, hız ve doluluk ortalamaları hesaplanır. Her pencere için `n_records` ve en büyük üretim zamanı olan `last_ts_produced_ms` de tutulur. Üretilen göstergeler `foreachBatch` aracılığıyla hem ClickHouse'taki `traffic.indicators` tablosuna yazılır hem de karar servisinin tükettiği `traffic.indicators` Kafka topic'ine yayımlanır. Spark işi karar/eşik mantığını içermez; bu ayrım analiz ve kontrol katmanlarını bağımsız tutar.

Akış ayarları `.env` üzerinden gelir: `SPARK_WINDOW_SECONDS=5`, `SPARK_WATERMARK_SECONDS=2`, `SPARK_TRIGGER_SECONDS=1` ve `SPARK_SHUFFLE_PARTITIONS=4`. Beş saniyelik pencere, saniyede altı ham kayıt üreten akış için kısa ve karşılaştırılabilir gösterge aralığı sağlar. İki saniyelik watermark, geç ulaşan event-time kayıtlarına tolerans tanır; bir saniyelik trigger mikro-batch'lerin düzenli kontrol edilmesini sağlar. Dört shuffle partition, küçük hacimli bu yerel akışta Spark'ın varsayılan yüksek partition sayısının getireceği gereksiz batch maliyetini azaltır.

### ClickHouse Tabloları ve Veri Yazımı

`clickhouse/init/01_tables.sql`, `traffic` veritabanını ve üç `MergeTree` tablosunu oluşturur. `traffic.indicators`, Spark'ın pencere bazlı göstergelerini (SQL ayrılmış kelimesi nedeniyle `group` alanı `grp` olarak saklanır); `traffic.control_events`, köprü tarafından yayımlanan uygulanmış sinyal planı olaylarını; `traffic.latency_log` ise aynı kontrol olaylarından türetilen gecikme ölçümlerini saklar. Tablolar `run_id`, kavşak, grup ve zaman alanları etrafında sıralanır; böylece koşu bazlı inceleme ve zaman serisi sorguları verimli biçimde yapılabilir. Spark `indicators` tablosuna doğrudan yazar. `events-sink` ise Kafka `control.events` topic'ini tüketerek olay ve gecikme kayıtlarını ClickHouse'a toplu yazar ve başarılı yazımdan sonra Kafka offset'ini commit eder.

### Grafana Provisioning ve Erişim

Grafana, `grafana/provisioning/datasources/clickhouse.yml` dosyasındaki provisioning tanımıyla `ClickHouse` adlı varsayılan veri kaynağını oluşturur. Bağlantı Docker ağı içindeki `clickhouse:9000` native protokolünü, `traffic` veritabanını ve `.env` içindeki ClickHouse kullanıcı bilgilerini kullanır. `grafana/provisioning/dashboards/dashboards.yml`, `/var/lib/grafana/dashboards` klasörünü dashboard sağlayıcısı olarak tanımlar; `grafana/dashboards/trafik-kontrol.json` bu klasöre volume ile bağlanır. Böylece veri kaynağı ve dashboard ilk kurulumda elle içe aktarılmadan hazır hâle gelir.

**Giriş:** `http://localhost:3000` (port: `GRAFANA_PORT`). Kullanıcı adı `GRAFANA_ADMIN_USER` (varsayılan `admin`), şifre `GRAFANA_ADMIN_PASSWORD` değeridir; bu değer boşsa yeni kurulumda Grafana varsayılanı `admin` geçerlidir. Mevcut bir `grafana_data` volume’ü ilk kurulumdaki şifreyi korur.

**Uyarı:** `docker compose down -v` ClickHouse ve Grafana verilerini siler.

### Sistem Metrikleri ve Veri Sürekliliği Kanıtı

`docs/results/latency.csv`, 15 canlı adaptif koşudan 481 uygulanmış kontrol olayını içerir. Bu verilerden hesaplanan ortalama SUMO üretiminden köprüye ulaşmaya kadar olan pipeline gecikmesi **5,54 sn** (p95: **6,01 sn**), çevrim başını bekleme **28,72 sn**, uçtan uca gecikme **34,26 sn** (p95: **89,00 sn**) olarak ölçülmüştür. Senaryo bazında uçtan uca ortalamalar **Normal trafik: 31,04 sn**, **Ana yönde artış: 34,29 sn** ve **Yan sokak yoğunluğu: 36,92 sn**'dir. Ham akış hızı 3 kavşak × 2 grup × saniyede 1 kayıt = **6 kayıt/sn** olup 15 canlı koşu sonunda ClickHouse `traffic.indicators` tablosuna toplam **27.162** pencere satırı yazılmıştır.

**Pencere sürekliliği:** Tam bir dakikada her kavşak/grup için 12 pencere beklenir. Grafana’daki *Akış sürekliliği* paneli (`docs/img/05_grafana_tum_zaman.png`) dakikaların çoğunda 12 değerini, bazı dakikalarda ise düşüş gösterir. Panel `g1`/`g2` ayrımı yapmaz; grup bazında kontrol için aşağıdaki sorgu kullanılır:

```sql
-- Bir koşunun tam dakika aralığını UTC olarak girin (ilk/son kısmi dakikaları dahil etmeyin).
WITH
    'S2_adaptive_seed1' AS selected_run,
    toDateTime('2026-12-23 16:41:00', 'UTC') AS start_minute,
    toDateTime('2026-12-23 17:07:00', 'UTC') AS end_minute,
    expected AS
    (
        SELECT
            selected_run AS run_id,
            junction,
            grp,
            start_minute + toIntervalMinute(number) AS minute_utc
        FROM numbers(dateDiff('minute', start_minute, end_minute))
        CROSS JOIN (SELECT arrayJoin(['K1', 'K2', 'K3']) AS junction)
        CROSS JOIN (SELECT arrayJoin(['g1', 'g2']) AS grp)
    ),
    observed AS
    (
        SELECT
            run_id,
            junction,
            grp,
            toStartOfMinute(window_start) AS minute_utc,
            uniqExact(window_start) AS windows_seen
        FROM traffic.indicators
        WHERE run_id = selected_run
          AND window_start >= start_minute
          AND window_start < end_minute
        GROUP BY run_id, junction, grp, minute_utc
    )
SELECT
    e.run_id,
    e.junction,
    e.grp,
    e.minute_utc,
    ifNull(o.windows_seen, 0) AS windows_seen,
    if(windows_seen = 12, 'OK', 'MISSING') AS status
FROM expected AS e
LEFT JOIN observed AS o
    ON e.run_id = o.run_id
   AND e.junction = o.junction
   AND e.grp = o.grp
   AND e.minute_utc = o.minute_utc
ORDER BY e.minute_utc, e.junction, e.grp;
```

## Deney Sonuçları

### Trafik Performansı (30 Koşu, 5 Seed Ortalaması ± Standart Sapma)

| Senaryo | Metrik | Sabit Zamanlı | Adaptif | İyileşme % (+ = adaptif iyi) |
| :--- | :--- | :---: | :---: | :---: |
| **Normal trafik** | Ortalama bekleme süresi (s) | 52.9 ± 7.3 | 41.6 ± 6.1 | **+21.2** |
| **Normal trafik** | Ortalama toplam kuyruk uzunluğu (m) | 78.2 ± 16.0 | 61.6 ± 14.1 | **+21.2** |
| **Normal trafik** | Ortalama seyahat süresi (s) | 192.3 ± 9.4 | 176.8 ± 7.7 | **+8.1** |
| **Normal trafik** | Throughput (araç/saat) | 721.5 ± 61.4 | 720.4 ± 56.0 | \-0.1 |
| **Normal trafik** | Ortalama hız (km/sa) | 28.1 ± 1.4 | 30.0 ± 1.5 | **+6.8** |
| **Normal trafik** | Araç başına duruş sayısı (adet) | 1.9 ± 0.2 | 1.8 ± 0.2 | **+6.8** |
| **Ana yönde artış** | Ortalama bekleme süresi (s) | 105.6 ± 31.5 | 92.6 ± 18.1 | **+12.3** |
| **Ana yönde artış** | Ortalama toplam kuyruk uzunluğu (m) | 198.7 ± 67.4 | 171.9 ± 37.5 | **+13.5** |
| **Ana yönde artış** | Ortalama seyahat süresi (s) | 259.4 ± 37.7 | 242.3 ± 22.5 | **+6.6** |
| **Ana yönde artış** | Throughput (araç/saat) | 876.2 ± 37.8 | 877.8 ± 40.1 | +0.2 |
| **Ana yönde artış** | Ortalama hız (km/sa) | 22.1 ± 2.6 | 23.3 ± 2.0 | **+5.4** |
| **Ana yönde artış** | Araç başına duruş sayısı (adet) | 2.8 ± 0.3 | 2.5 ± 0.3 | **+8.7** |
| **Yan sokak yoğunluğu** | Ortalama bekleme süresi (s) | 127.4 ± 26.8 | 133.6 ± 31.8 | \-4.9 |
| **Yan sokak yoğunluğu** | Ortalama toplam kuyruk uzunluğu (m) | 276.8 ± 64.6 | 289.6 ± 73.1 | \-4.6 |
| **Yan sokak yoğunluğu** | Ortalama seyahat süresi (s) | 270.5 ± 35.9 | 276.7 ± 37.3 | \-2.3 |
| **Yan sokak yoğunluğu** | Throughput (araç/saat) | 994.6 ± 21.9 | 989.3 ± 32.5 | \-0.5 |
| **Yan sokak yoğunluğu** | Ortalama hız (km/sa) | 18.0 ± 2.2 | 17.4 ± 2.4 | \-3.1 |
| **Yan sokak yoğunluğu** | Araç başına duruş sayısı (adet) | 3.2 ± 0.6 | 3.3 ± 0.5 | \-4.5 |

![Bekleme Süresi ve Yüzde İyileşme](docs/results/bekleme_suresi.png)

![Tüm Metriklerde Sabit Zamanlı ve Adaptif Karşılaştırma](docs/results/karsilastirma_tum_metrikler.png)

### Sistem ve Akış Metrikleri (15 Canlı Adaptif Koşu, `n = 481` Kontrol Olayı)

| Metrik | Ortalama | Medyan | p95 | Maksimum | Açıklama |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`pipeline_ms`** | 5544 ms (\~5,5 sn) | 5992 ms | 6012 ms | 6048 ms | SUMO → Kafka → Spark (5 sn pencere) → Decision → Bridge alımı |
| **`apply_wait_ms`** | 28717 ms (\~28,7 sn) | 23000 ms | 83008 ms | 90006 ms | Güvenlik gereği bir sonraki çevrim başını (`phase == 0`) bekleme |
| **`latency_ms`** | 34261 ms (\~34,3 sn) | 28999 ms | 89004 ms | 96007 ms | Toplam uçtan uca gecikme (`pipeline_ms + apply_wait_ms`) |

* **İşlenen kayıt hızı:** 3 kavşak × 2 grup × 1 kayıt/sn = **6 kayıt/saniye** (15 canlı koşuda ClickHouse `traffic.indicators` tablosuna toplam **27.162** pencere satırı yazıldı).
* **Akış sürekliliği:** Bkz. yukarıdaki *Pencere sürekliliği* açıklaması ve SQL sorgusu.
* **Kısa değerlendirme:** Normal trafikte (**Normal trafik**) bekleme süresi ve kuyruk uzunluğu **%21,2**, ana yön talep artışında (**Ana yönde artış**) bekleme **%12,3** ve kuyruk **%13,5** azalmıştır (ana yönde artış senaryosunda seed'ler arası standart sapma da belirgin biçimde daralmıştır). Üç yan sokaktan eşzamanlı aşırı katılımın olduğu **Yan sokak yoğunluğu** senaryosunda ise her iki yönde eşzamanlı kuyruk birikmesi toplam **52 kez** `prio_g1 ↔ prio_g2` karşılıklı öncelik geçişine yol açtığından (normal trafik senaryosunda 2, ana yönde artış senaryosunda 15), tek yön öncelikli sabit eşik kontrolü sabit zamanlı plana göre **%4,9** daha yüksek bekleme üretmiştir.

## Farklı Bir Trafik Ağıyla Kullanım

1. `sumo/osm_bbox.osm.xml` dosyasını yeni bölgenin OSM çıkarımıyla değiştirin. `sumo/build_net.sh` içindeki `--tls.unset` kimlikleri bu ağa özeldir, güncelleyin. Üretilen `net.net.xml` dosyasını `net.final.net.xml` olarak kaydedin.
2. `sumo/tls_map.yaml` içindeki `tls_id` değerlerini yeni kavşaklara göre düzenleyin ve `python sumo/make_tls_programs.py` çalıştırın (her kavşakta iki yeşil faz beklenir).
3. `sumo/demand.yaml` içindeki kenar çiftlerini güncelleyin ve `python sumo/make_flows.py` çalıştırın.
4. Eşikleri `decision/config.yaml` üzerinden ayarlayın. Grafana panelleri ve yukarıdaki SQL `K1–K3` adlarını varsayabilir.

## Klasör Yapısı

```text
bridge/       SUMO <-> Kafka köprüsü (TraCI) ve Dockerfile
clickhouse/   ClickHouse tablo şemaları (indicators, control_events, latency_log)
common/       Ortak ayar yükleyici
consumer/     control.events -> ClickHouse yazıcı servisi
decision/     Eşik + hysteresis karar servisi, config.yaml ve pytest testleri
docs/         Mesaj sözleşmesi, rapor bölümleri, görseller ve analiz çıktıları (docs/results/)
experiments/  run_all.sh, analyze.py, loopback ve çevrimdışı test araçları
grafana/      Provisioning yapılandırması ve Trafik Kontrol Paneli JSON
infra/        Docker Compose orkestrasyonu ve mock üreticiler
spark/        Spark Structured Streaming işi (indicators_job.py)
sumo/         OSM verisi, SUMO ağı, sinyal programları, talep ve rota dosyaları
```

## Üçüncü Taraf Yazılım ve Veri

SUMO (EPL-2.0), OpenStreetMap (ODbL), Apache Kafka, Apache Spark, ClickHouse, Grafana, `confluent-kafka`, `clickhouse-connect`, `PyYAML`, `pandas`, `matplotlib`, `pytest`. Sürüm bilgileri `requirements.txt` ve `infra/docker-compose.yml` içindedir.

## Bilinen Sınırlamalar

* Spark pencereleri duvar saatine göre 5 sn'dir; canlı deneyler `SPEED=1` gerçek zamanlı hızda yürütülmüştür.
* Sinyal programları yalnızca 90 sn'lik çevrim başında değiştirildiği için `apply_wait_ms` bir çevrim süresine kadar uzayabilir.
* Çok yönlü aşırı doygunlukta (yan sokak yoğunluğu) sabit eşikli tek yön önceliği kavşakları `prio_g1 ↔ prio_g2` arasında salınıma sokabilmektedir; dinamik yeşil süre tahsisi veya koridor koordinasyonu gelecek çalışma olarak ele alınabilir.