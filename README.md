# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Yazılım Geliştirme – I, 2. Proje | Kocaeli Üniversitesi

## Proje Özeti

SUMO ile simüle edilen gerçek bir yol ağındaki (OpenStreetMap, Kocaeli / İzmit) trafik verisi Kafka ve Spark Structured Streaming ile gerçek zamanlı işlenir. Eşik tabanlı bir karar servisi, kavşaklardaki yoğunluğa göre sinyal planını seçer ve kararı simülasyona geri gönderir. Sabit zamanlı kontrol ile adaptif kontrol aynı ağ, aynı talep ve aynı rastgele tohumlarla karşılaştırılır. Makine öğrenmesi veya pekiştirmeli öğrenme kullanılmaz.

## Mimari

```
SUMO ─TraCI─> producer ──> [traffic.raw] ──> Spark ──> [traffic.metrics] ──> controller
   ^              ^                              └──> ClickHouse ──> Grafana        │
   └─ setProgram ─┴────────── [traffic.control] <────────────────────────────────────┘
```

Analiz ve kontrol katmanları ayrıdır: Spark yalnızca pencere bazlı göstergeleri hesaplar, kararı controller servisi verir.

| Servis | Görev |
|---|---|
| `producer` | SUMO'yu TraCI ile çalıştırır, kavşak bazlı ölçümleri `traffic.raw` topic'ine yazar, `traffic.control` komutlarını okuyup sinyal planını uygular. |
| `kafka` | Olay akışı (Apache Kafka 3.9.0, KRaft modu, tek broker). |
| `kafka-init` | `traffic.raw`, `traffic.metrics` ve `traffic.control` topic'lerini açılışta oluşturur, sonra kapanır. |
| `spark` | Spark Structured Streaming (3.5.8, `local[2]`). `traffic.raw` verisini 10 saniyelik pencerelerde işler, sonucu `traffic.metrics` topic'ine ve ClickHouse'a yazar. |
| `controller` | `traffic.metrics` topic'ini okur, eşik kurallarını uygular, kararı `traffic.control` topic'ine yazar. |
| `clickhouse` | Zaman serisi ve analitik depolama (24.8). |
| `grafana` | Gerçek zamanlı dashboard (Grafana OSS 11.3.0, ClickHouse eklentisi). |

![Sistem Mimarisi ve Veri Akışı](docs/architecture.png)

Mesaj alanları, tipler ve birimler için [docs/messages.md](docs/messages.md) dosyasına bakın.

## Gereksinimler

- Docker Desktop (Windows'ta WSL2 ile) ve Docker Compose v2
- Git
- WSL2'ye en az 6 GB bellek ayrılması önerilir (5 GB ile de 8 GB RAM'li bir bilgisayarda çalıştırılmıştır). Windows'ta `C:\Users\<KULLANICI>\.wslconfig` dosyası:
  ```
  [wsl2]
  memory=6GB
  processors=4
  ```
  Değişiklikten sonra `wsl --shutdown` çalıştırıp Docker Desktop'ı yeniden başlatın.
- Spark ilk açılışta Kafka paketini indirir, bu nedenle ilk çalıştırmada internet bağlantısı gerekir.
- Python 3.11 (`py -3.11` komutu çalışmalı). Deney betikleri (`experiments/readiness_probe.py`, `experiments/run_clock.py`) bunu kullanır.
- Windows PowerShell 5.1 veya üzeri. Betikler çalışmazsa bir kez `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` çalıştırın.
- Yalnızca yerel geliştirme için (isteğe bağlı): SUMO 1.28.0 (sumo.dlr.de). Docker ile çalıştırmak için gerekmez.

## Hızlı Başlangıç

```bash
git clone https://github.com/meryemDemir00/adaptive-traffic-signal-control-.git
cd adaptive-traffic-signal-control-

# Ortam dosyasını oluşturun (Windows PowerShell: Copy-Item .env.example .env)
cp .env.example .env

# Altyapı, Spark ve controller servislerini başlatın
docker compose up -d --build

# Servislerin durumuna bakın (kafka-init işini bitirip "Exited (0)" olur)
docker compose ps
```
İlk kurulum yaklaşık 10-20 dakika sürer (imajlar indirilir ve derlenir; Spark ilk açılışta Kafka paketini indirir). Producer imajı SUMO ile birlikte ilk koşuda derlenir (yaklaşık 2 dakika); önceden derlemek için `docker compose --profile sim build producer` çalıştırılabilir.
Tüm yapılandırma değerleri (topic adları, ClickHouse bağlantısı, pencere süresi, kontrol parametreleri) `.env` dosyasından okunur, kodda gömülü değildir. Örnek değerler `.env.example` içindedir.

Erişim adresleri:

| Servis | Adres |
|---|---|
| Grafana | http://localhost:3000 (varsayılan kullanıcı `admin`, şifre `admin`; ilk girişte değiştirme adımı atlanabilir) |
| ClickHouse (HTTP) | http://localhost:8123 |
| Kafka (bilgisayardan erişim) | `localhost:29092` |

Grafana'da **Adaptif Trafik Sinyal Kontrolu** dashboard'u ve ClickHouse veri kaynağı dosyadan otomatik yüklenir, elle ayar gerekmez.

## Simülasyon Koşusu Çalıştırma

Önce Python ortamını hazırlayın (bir kez):

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```

Senaryolar: `normal`, `demand_surge` (ani talep artışı), `lane_closure` (şerit kapanması). Kontrol modları: `fixed` (sabit zamanlı) ve `adaptive` (eşik tabanlı).

```powershell
docker compose --profile sim run --rm producer --run-id exp_demo_v3_s1 --scenario demand_surge --mode adaptive --seed 1 --step-delay 0.05 --run-start-ms $(python experiments/run_clock.py)
```

`--run-start-ms` verilmezse producer sistem saatini kullanır; ardışık koşularda Spark'ın ilk pencereleri geç veri sayıp atabilir.


Önemli kurallar:

- **Yığını bir kez başlatın, hazır olma sondasını çalıştırın, sonra seriyi başlatın.** `experiments/run_clock.py` koşular arasında olay zamanını monoton artırdığı için Spark'ı her koşudan önce yeniden oluşturmak gerekmez:
  ```powershell
  docker compose up -d
  python experiments/readiness_probe.py
  .\experiments\run_all_v3.ps1
  ```
- **`run_all_v3.ps1` tamamlanmış koşuları atlar.** Depoda 18 koşunun kaydı (`experiments/results/run_log_v3.csv`) bulunduğundan, koşuları sıfırdan yeniden üretmek için önce bu dosyayı silin: `Remove-Item experiments\results\run_log_v3.csv`. 18 koşunun tamamı yaklaşık 1-1,5 saat sürer.
- **Tek bir yeni koşuyu denemek için** kayıtlı olmayan bir seed verin (yaklaşık 4-5 dakika):
  ```powershell
  .\experiments\run_all_v3.ps1 -Scenarios normal -Seeds 4 -Modes fixed
  ```
  Kullanılabilir seçenekler: `-Scenarios`, `-Seeds`, `-Modes`, `-StepDelay` (varsayılan 0,05).
- **Elle başlatılan bir koşunun son penceresi** bir sonraki veri gelene kadar kapanmaz. `python experiments/readiness_probe.py` komutu son pencereleri kapatır (toplu çalıştırma betiği bunu kendisi yapar).
- **Dashboard** yalnızca `exp_` ile başlayıp `_v3_` içeren `run_id` değerlerini gösterir. Elle koşu başlatırken örneğin `--run-id exp_demo_v3_s1` kullanın.
- Karşılaştırmanın adil olması için sabit ve adaptif koşularda aynı senaryo, aynı seed ve aynı `--step-delay` değeri kullanılmalıdır.
- Aynı `run_id` ikinci kez kullanılmamalıdır.

Koşu çıktıları `experiments/results/` klasörüne yazılır.

## Karar Mantığı (Eşik Tabanlı Kontrol)

Spark her kavşak için 10 simülasyon saniyelik pencerede `avg_queue` (kuyruk), `avg_wait`, `avg_speed` ve `avg_occupancy` değerlerini hesaplar. Controller kuyruk değerini kavşağın eşiğiyle karşılaştırır:

- **Eşikler tahminle değil veriyle belirlenmiştir.** Normal senaryonun sabit zamanlı koşularından Spark'ın 10 saniyelik pencere ortalamaları (`avg_queue`) alınmış, her kavşak için birleşik P90 hesaplanmış ve yüksek yoğunluk eşiği olarak kullanılmıştır. Kalibrasyon için ayrı tutulan 101, 102 ve 103 seed'leri kullanılmıştır; deney koşuları 1, 2 ve 3 seed'leriyle yapıldığından kalibrasyon ile değerlendirme verisi birbirinden bağımsızdır.
- **Hysteresis:** Yüksek yoğunluğa girmek için kuyruk eşiği aşmalı, çıkmak için eşiğin 0,8 katının altına inmelidir.
- **Ardışık pencere:** Yüksek yoğunluk art arda `CONTROL_CONSECUTIVE_WINDOWS` (varsayılan 3) pencere sürerse plan değişir.
- **Minimum kontrol aralığı:** Bir kavşakta iki plan değişikliği arasında en az `CONTROL_MIN_INTERVAL_SECONDS` (varsayılan 30) simülasyon saniyesi geçer.
- **Plan seçimi:** Ana yön kuyruğu yan yön kuyruğunun `dominance_ratio` (1,5) katından büyükse program `1` (ana yön öncelikli), yan yön büyükse program `2` (yan yön öncelikli) seçilir. Yoğunluk düşünce varsayılan program `0` (sabit zamanlı plan) tekrar devreye girer.
- **Sabit zamanlı modda** controller karar yazmaz, ancak veri hattı aynı şekilde çalışır; böylece iki modun sistem yükü eşit olur.

Eşik değerleri ve kontrol parametreleri `config/thresholds.yaml`, ana/yan yön şerit grupları `config/approaches.yaml` dosyasındadır.

| Kavşak (`tls_id`) | Ad | Orta eşiği (0,5 × P90) | Yüksek girişi (P90) | Yüksek çıkışı (0,8 × P90) |
|---|---|---|---|---|
| `cluster_1295374282_1295466141_9650452537` | Izmit Merkez Bati Kavsagi | 3,8 | 7,6 | 6,1 |
| `cluster_2361311906_2361311907` | Izmit Merkez Ana Kavsak | 5,7 | 11,4 | 9,1 |
| `cluster_4883607431_8149761648` | Izmit Merkez Dogu Kavsagi | 4,0 | 8,0 | 6,4 |

Kavşaklar veri üzerinden **düşük (`low`)**, **orta (`medium`)** ve **yüksek (`high`)** yoğunluk düzeylerine ayrılır (`medium` eşiği izleme ve sınıflandırma amaçlıdır). Sinyal planı değişikliği yalnızca **yüksek** yoğunlukta (P90 eşiği ve `0,8 × P90` hysteresis bandı) art arda 3 pencere (30 simülasyon saniyesi) boyunca sürdüğünde tetiklenir; düşük ve orta düzeylerde varsayılan dengeli program (`0`) korunur. Böylece olağan kırmızı ışık birikmeleri ve orta yoğunluktaki dalgalanmalar gereksiz plan değişimine yol açmaz.

## Deney Sonuçları (v3)

Sabit zamanlı (`fixed`) ve eşik tabanlı adaptif (`adaptive`) kontrol; üç senaryoda (`normal`, `lane_closure`, `demand_surge`) ve üç farklı seed (1, 2, 3) ile toplam **18 koşuda** karşılaştırılmıştır. Yüzde değişim hesabı `(adaptif − sabit) / sabit × 100` formülüyle yapılmıştır.

### Trafik Performansı (3 Seed Ortalaması)

| Senaryo | Mod | Tamamlanan Araç | Ort. Bekleme (s) | Ort. Zaman Kaybı (s) | Ort. Yolculuk Süresi (s) | Ort. Hız (m/s) |
|---|---|---|---|---|---|---|
| `normal` | Sabit | 881,0 | 36,33 | 60,76 | 124,63 | 15,04 |
| `normal` | Adaptif | 882,7 | 30,97 | 54,83 | 118,80 | 15,30 |
| `normal` | **Değişim** | **+1,7 (+%0,2)** | **-%14,76** | **-%9,75** | **-%4,68** | **+%1,73** |
| `lane_closure` | Sabit | 936,0 | 40,83 | 66,06 | 129,93 | 15,01 |
| `lane_closure` | Adaptif | 993,3 | 32,74 | 57,58 | 122,20 | 15,34 |
| `lane_closure` | **Değişim** | **+57,3 (+%6,1)** | **-%19,81** | **-%12,84** | **-%5,95** | **+%2,20** |
| `demand_surge` | Sabit | 1107,3 | 97,01 | 140,57 | 201,90 | 13,38 |
| `demand_surge` | Adaptif | 1013,0 | 97,31 | 144,48 | 210,12 | 11,35 |
| `demand_surge` | **Değişim** | **-94,3 (-%8,5)** | **+%0,31** | **+%2,79** | **+%4,07** | **-%15,17** |

> *Not: Araç bazlı çıktılardan (tripinfo) doğrudan alınan temel gecikme ve geçiş metrikleri ile ClickHouse (`traffic.metrics`) pencere ortalamalarından çekilen ortalama hız (`avg_speed`) değerleri raporlanmıştır; duruş sayısı bu deney serisinde ayrıca tablolaştırılmamıştır.*

### Sistem Performansı ve Karar Davranışı (Adaptif Koşular)

| Senaryo | Veri Tamlığı | Ort. E2E Gecikme (s) | Plan Değişikliği (Koşu Başına) | Toplam Plan Değişikliği (3 Seed) |
|---|---|---|---|---|
| `normal` | %100 (720 pencere) | 4,46 | 2 – 4 | 10 |
| `lane_closure` | %100 (720 pencere) | 4,05 | 43 – 48 | 138 |
| `demand_surge` | %100 (720 pencere) | 4,86 | 52 – 55 | 159 |

- Tüm 18 koşuda veri kaybı olmadan **%100 veri tamlığı** (koşu başına 3600 kayıt, 720 pencere) sağlanmıştır.
- Dokuz adaptif koşuda ortalama uçtan uca gecikme **4,45 sn** (medyan **4,28 sn**), işlem hızı ise 18 koşuda ortalama **19,96 kayıt/sn** ölçülmüştür.

### Görsel Özet (Trafik Performansı ve Sistem Gecikmesi)

![Ortalama Bekleme Süresi ve Zaman Kaybı](experiments/results/figures/kpi_waiting_and_timeloss_v3.png)

![Tamamlanan Araç Sayısı ve Yolculuk Süresi](experiments/results/figures/kpi_throughput_and_duration_v3.png)

![Uçtan Uca Sistem Gecikmesi ve Plan Değişimi](experiments/results/figures/system_e2e_latency_v3.png)

### Bulgular ve Sınırlılıklar

- **Senaryo bazlı etki:** Adaptif kontrol ortalama bekleme süresini `normal` (-%14,76) ve `lane_closure` (-%19,81) senaryolarında azaltmış, `lane_closure` senaryosunda tamamlanan araç sayısını +%6,1 artırmıştır. `demand_surge` senaryosunda ise fayda sağlamamış ve tamamlanan araç sayısını -%8,5 düşürmüştür.
- **Karar titreşimi:** Yoğunluk altında planlar sık değişmiştir; `lane_closure` senaryosunda değişikliklerin çoğu Batı kavşağında (`0 ↔ 2`), `demand_surge` senaryosunda ise %59'u ana yön ve yan yön planları arasında doğrudan geçiş (`1 ↔ 2`) şeklinde gerçekleşmiştir.
- **Uygulama gecikmesi:** Ortalama 4,45 sn gerçek zamanlı uçtan uca gecikme, simülasyonun yaklaşık 14 kat hızlı ilerlemesi nedeniyle simülasyon zamanında ortalama **58,3 saniyeye** (~1 dakika) karşılık gelmiştir.
- **Aykırı koşular:** `exp_demand_surge_adaptive_v3_s3` (83,6 sn tekil gecikme) ve `exp_normal_fixed_v3_s2` (496 sn süre, 7,3 kayıt/sn) koşuları yerel makinedeki geçici kaynak duraksamasına bağlanmıştır; bu koşularda da veri tamlığı %100'dür.
- **Örneklem ve kapsam:** Sonuçlar tek bir yol ağı, üç kavşak, sentetik talep ve senaryo/mod başına 3 seed ile elde edildiğinden istatistiksel kesinlik değil eğilim olarak yorumlanmalıdır; ayrıca controller yalnızca yüksek yoğunluk eşiğini kullanan iki durumlu (`yüksek` / `değil`) bir yapıdadır.

## Dashboard ve Ölçümler

Grafana panelleri (üstteki listeden koşu seçilir):

- Üç kavşağın anlık durumu (kuyruk, bekleme, hız, seçili sinyal planı)
- Kuyruk uzunluğu ve ortalama bekleme süresi grafikleri
- Seçili sinyal planı ve kontrol değişikliklerinin zaman çizelgesi
- Spark aşaması ve uçtan uca gecikme
- Koşu bazlı sistem metrikleri ve tüm koşuların karşılaştırma tablosu

Gecikme zinciri dört gerçek zaman damgasıyla kaydedilir: `produced_at_ms` (producer) → `spark_out_at_ms` (Spark) → `decided_at_ms` (controller) → `applied_at_ms` (plan uygulandığında). Uçtan uca gecikme `applied_at_ms − source_produced_at_ms` olarak hesaplanır.

ClickHouse (`traffic` veritabanı):

| Nesne | İçerik |
|---|---|
| `metrics` | Spark'ın pencere sonuçları (kavşak, koşu, senaryo, mod, göstergeler, kayıt sayısı) |
| `control_events` | Controller kararları ve planın uygulandığı an |
| `run_system_metrics` (görünüm) | Koşu başına işlenen kayıt/saniye, veri akışı sürekliliği, en uzun boşluk, karar sayısı ve gecikme özeti |
| `raw_samples` | Ham ölçümler için ayrılmış tablo, mevcut sürümde doldurulmaz |

Koşu özetini komut satırından görmek için:

```bash
docker exec clickhouse clickhouse-client --user <CLICKHOUSE_USER> --password <CLICKHOUSE_PASSWORD> \
  -q "SELECT * FROM traffic.run_system_metrics FORMAT Vertical"
```

Kullanıcı adı ve şifre `.env` dosyasındaki değerlerdir.

## Klasör Yapısı

```
.
├── docker-compose.yml        # Tüm servislerin tanımı
├── .env.example              # Yapılandırma şablonu (.env olarak kopyalanır)
├── requirements-dev.txt      # Yerel geliştirme için Python paketleri
├── clickhouse/init.sql       # ClickHouse tabloları ve görünüm
├── config/
│   ├── thresholds.yaml       # Kavşak bazlı eşikler ve kontrol parametreleri
│   └── approaches.yaml       # Ana/yan yön şerit grupları
├── docs/messages.md          # Kafka mesaj sözleşmesi
├── experiments/results/      # Koşu çıktıları
├── grafana/provisioning/     # Veri kaynağı ve dashboard (otomatik yüklenir)
├── services/
│   ├── producer/             # SUMO TraCI → Kafka, plan uygulayıcı
│   ├── spark_job/            # Spark Structured Streaming işi
│   └── controller/           # Eşik tabanlı karar servisi
└── sumo/                     # Ağ, rotalar ve senaryo dosyaları
```

## Yerel Geliştirme (İsteğe Bağlı)

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```

## Yeniden Üretilebilirlik Testi

Sistem, GitHub deposu boş bir klasöre klonlanarak sıfırdan test edilmiştir (13 Aralık 2026). Test ortamı: 8 GB RAM'li bir Windows bilgisayarı, Docker Desktop 4.99 (WSL2, 5 GB bellek), Docker Compose v5.7 ve Python 3.11.9. `.env.example` dosyası `.env` olarak kopyalanıp `docker compose up -d --build` çalıştırıldığında altı servisin tamamı ayağa kalkmış, ClickHouse tabloları ve görünümü kendiliğinden oluşmuş, tek bir `normal` / `fixed` koşusunda 717 pencere ve 3585 kayıtla yüzde 100 veri tamlığı elde edilmiştir*(3 kavşak × 239 pencere; son pencere bir sonraki koşu/hazır olma sondası gelmeden kapanmadığı için 720 yerine 717 görünür, veri kaybı yoktur)*. Test sırasında `clickhouse/init.sql` içindeki kullanıcı oluşturma komutunun ilk kurulumu engellediği görülmüş ve düzeltilmiştir. 
SUMO 1.28.0 yerelde kurulu olmalıdır (`sumo --version`, `netconvert --version`). Yerelden çalışan bir producer, Docker'daki Kafka'ya `localhost:29092` üzerinden bağlanır.
Toplu çalıştırma betiği (`run_all_v3.ps1`) ayrıca tek bir yeni koşuyla (`normal`, `fixed`, seed 4) denenmiş; yığının açılması, producer imajının derlenmesi, hazır olma sondası ve koşu sonu doğrulaması (kavşak başına 240 pencere, 1200 kayıt) hatasız tamamlanmıştır.

## Sorun Giderme

| Belirti | Çözüm |
|---|---|
| `failed to connect to the docker API` | Docker Desktop açık değil, uygulamayı başlatın. |
| `spark` sürekli `Restarting` | `docker compose logs spark --tail 40` ile hata satırına bakın. Hesap şeması değiştiyse `docker compose up -d --force-recreate spark` ile sıfırlayın. |
| Koşunun başındaki pencereler tabloda yok | Koşu `--run-start-ms` olmadan başlatılmıştır. Koşuyu `experiments/run_clock.py` çıktısıyla başlatın ya da Spark'ı `docker compose up -d --force-recreate spark` ile sıfırlayıp yaklaşık 60 saniye bekleyin. |
| ClickHouse `Authentication failed` | `.env` içindeki `CLICKHOUSE_USER` ve `CLICKHOUSE_PASSWORD` değerleri ClickHouse'un ilk oluşturulduğu değerlerle aynı olmalıdır. |
| Grafana'da `No data` | Üstteki **Kosu (run_id)** listesinden bir koşu seçin. Liste yalnızca `exp_` ile başlayıp `_v3_` içeren koşuları gösterir; kendi koşunuza örneğin `exp_demo_v3_s1` adını verin. |

## Harita, Veri ve Üçüncü Taraf Yazılımlar

- **Yol ağı:** OpenStreetMap, © OpenStreetMap contributors (ODbL lisansı). Kocaeli / İzmit'te, aynı arter üzerinde birbirini etkileyen üç sinyalli kavşak (kimlikleri ve adları config/approaches.yaml içindedir) seçilmiş ve SUMO ağına dönüştürülmüştür.
- **Trafik talebi:** Gerçek sayım verisi kullanılmamıştır; talep kontrollü ve tekrarlanabilir biçimde sentetik üretilmiştir.
- **Yazılımlar:** Eclipse SUMO (EPL-2.0), Apache Kafka, Apache Spark, ClickHouse, Grafana, Docker.
- **Python kütüphaneleri:** traci, sumolib, kafka-python, clickhouse-connect, PyYAML, python-dotenv, pandas, matplotlib, numpy.
