# Kafka Mesaj Sözleşmesi

Bu belge, servisler arasında Kafka üzerinden akan mesajların alanlarını, tiplerini ve birimlerini tanımlar. producer, Spark job'u ve controller bu sözleşmeye göre uyarlanır. Değişiklik gerekirse önce bu dosya güncellenir, sonra kod.

## Genel kurallar

|Konu|Karar|
|-|-|
|Mesaj biçimi|JSON, UTF-8, tek satır|
|Zaman damgaları|`*_ms` ile biten alanlar epoch milisaniye (tamsayı)|
|Simülasyon zamanı|`sim_time` saniye (ondalıklı olabilir)|
|Hız|m/s|
|Bekleme süresi|saniye|
|Doluluk (occupancy)|yüzde, 0-100 (SUMO'nun döndürdüğü değer)|
|Kuyruk|durmakta olan araç sayısı (SUMO `getLastStepHaltingNumber`)|
|Kafka anahtarı (key)|`run_id:tls_id`|
|Topic adları|`.env.example` içindeki değerler: `traffic.raw`, `traffic.metrics`, `traffic.control`|

`event_time_ms = run_start_ms + sim_time * 1000`. Spark pencereleri bu alanla çalışır, böylece simülasyon hızı sonucu etkilemez ve farklı koşular birbirine karışmaz. `run_start_ms` her koşuda `experiments/run_clock.py` tarafından üretilen monoton artan başlangıç zamanıdır; ardışık koşularda Spark watermark'ının geri gitmesini önler.

## Veri akışı

```
SUMO -TraCI-> producer -> \[traffic.raw] -> Spark -> \[traffic.metrics] -> controller
                                            |                                |
                                            +-> ClickHouse -> Grafana        |
   ^ setProgram <- producer <- \[traffic.control] <---------------------------+
```

## 1\. `traffic.raw`

Yazan: producer. Okuyan: Spark.
Sıklık: her 2 simülasyon saniyesinde, kavşak başına bir mesaj.

|Alan|Tip|Açıklama|
|-|-|-|
|`run_id`|string|Koşunun benzersiz kimliği|
|`scenario`|string|Senaryo adı (öneri: `normal`, `demand_surge`, `lane_closure`)|
|`mode`|string|`fixed` veya `adaptive`|
|`seed`|int|Rastgele tohum|
|`sim_time`|float|Simülasyon zamanı (s)|
|`event_time_ms`|int|`run_start_ms + sim_time*1000`|
|`produced_at_ms`|int|Mesajın producer tarafından üretildiği gerçek zaman|
|`tls_id`|string|Sinyalli kavşak kimliği|
|`total_halting`|int|Kavşağın tüm yaklaşım şeritlerindeki duran araç sayısı|
|`queue_main`|int|Ana yön gruplarındaki duran araç sayısı|
|`queue_side`|int|Yan yön gruplarındaki duran araç sayısı|
|`avg_waiting_time`|float|Yaklaşım şeritlerinde ortalama bekleme (s)|
|`avg_speed`|float|Yaklaşım şeritlerinde ortalama hız (m/s)|
|`avg_occupancy`|float|Ortalama doluluk (%)|
|`vehicle_count`|int|Yaklaşım şeritlerindeki araç sayısı|

Örnek:

```json
{"run_id":"r001","scenario":"normal","mode":"fixed","seed":1,"sim_time":120.0,"event_time_ms":1767000120000,"produced_at_ms":1767000005123,"tls_id":"cluster_1295374282_1295466141_9650452537","total_halting":7,"queue_main":5,"queue_side":2,"avg_waiting_time":4.8,"avg_speed":3.1,"avg_occupancy":12.4,"vehicle_count":18}
```

## 2\. `traffic.metrics`

Yazan: Spark. Okuyan: controller, ClickHouse.
Pencere: 10 simülasyon saniyesi, `run_id` + `tls_id` kırılımında.

|Alan|Tip|Açıklama|
|-|-|-|
|`run_id`|string|Koşunun benzersiz kimliği (`traffic.raw` ile aynı)|
|`tls_id`|string|Sinyalli kavşak kimliği (`traffic.raw` ile aynı)|
| `scenario` | string | Pencerenin ait olduğu senaryo (`traffic.raw` ile aynı) |
| `mode` | string | `fixed` veya `adaptive`. Controller sadece `adaptive` modda karar yayınlar |
|`window_start_ms`|int|Pencere başlangıcı (`event_time_ms` ekseninde)|
|`window_end_ms`|int|Pencere bitişi|
|`sim_time_end`|float|Pencerenin bittiği simülasyon zamanı (s)|
|`last_produced_at_ms`|int|Penceredeki en son `produced_at_ms` (gecikme ölçümü için)|
|`spark_out_at_ms`|int|Spark'ın sonucu yazdığı gerçek zaman|
|`avg_queue`|float|Pencere ortalaması `total_halting`|
|`avg_queue_main`|float|Pencere ortalaması `queue_main`|
|`avg_queue_side`|float|Pencere ortalaması `queue_side`|
|`avg_wait`|float|Pencere ortalaması `avg_waiting_time` (s)|
|`avg_speed`|float|Pencere ortalaması `avg_speed` (m/s)|
|`avg_occupancy`|float|Pencere ortalaması `avg_occupancy` (%)|
| `n_records` | int | Penceredeki ham kayıt sayısı (sistem metrikleri için) |

Spark yalnızca bu ortalamaları hesaplar. Düşük/orta/yüksek sınıflaması controller'da yapılır (analiz ve kontrol katmanları ayrı).

## 3\. `traffic.control`

Yazan: controller. Okuyan: producer, sinyal planını uygulayıcı.

|Alan|Tip|Açıklama|
|-|-|-|
|`run_id`|string|Koşunun benzersiz kimliği (kararın ait olduğu koşu)|
|`tls_id`|string|Plan değişikliği uygulanacak sinyalli kavşak kimliği|
|`program_id`|string|Uygulanacak sinyal programı (`0` sabit/varsayılan, `1` ana yön öncelikli, `2` yan yön öncelikli)|
|`decided_at_ms`|int|Controller'ın kararı verdiği gerçek zaman|
|`source_produced_at_ms`|int|Kararın dayandığı pencerenin `last_produced_at_ms` değeri|
|`sim_time`|float|Kararın dayandığı pencerenin `sim_time_end` değeri|
|`reason`|string|Kısa gerekçe (örn. `high_queue_main`, `return_to_default`)|

Plan uygulandıktan sonra producer `applied_at_ms` ve `applied_sim_time` değerlerini kaydeder. Bu iki alan `traffic.control` mesajında yoktur, producer bunları doğrudan ClickHouse `control_events` tablosuna yazar.

## Gecikme ölçümü

Gerçek zaman damgaları sırayla:

`produced_at_ms` (producer) → `spark_out_at_ms` (Spark) → `decided_at_ms` (controller) → `applied_at_ms` (producer, plan uygulandığında)

Toplam gecikme = `applied_at_ms - source_produced_at_ms`. Aşama payları da bu damgalardan ayrı ayrı hesaplanır. Simülasyon zamanı gecikmesi ise `applied_sim_time - sim_time` olarak hesaplanır; `applied_at_ms` ve `applied_sim_time` alanları `traffic.control` Kafka mesajında yer almaz, producer tarafından plan uygulandıktan sonra doğrudan ClickHouse `control_events` tablosuna yazılır.

## Kararlar

1. **Mesaj biçimi JSON.** Python (`kafka-python`) ve Spark (`from_json`) ile doğrudan çalışır, ek şema aracı gerekmez.
2. **Senaryo adları:** `normal`, `demand_surge`, `lane_closure`. Türkçe karakter ve boşluk kullanılmaz, dosya adlarında ve veritabanında sorun çıkarmaz.
3. **`total_halting = queue_main + queue_side`.** Yaklaşım şeritlerinin tamamı `config/approaches.yaml` içinde ana ya da yan gruba atanır. Hiçbir şerit grupsuz kalmaz, böylece toplam her zaman tutarlıdır.
4. **`tls_id`:** haritadan çıkan gerçek SUMO kavşak kimlikleri.
5. **Birim ve zaman kuralları** yukarıdaki "Genel kurallar" tablosundaki gibi: m/s, saniye, % doluluk, epoch ms.
6. **Örnekleme aralığı 2 simülasyon saniyesi.** 10 saniyelik pencerede yaklaşık 5 örnek düşer, ortalama için yeterlidir. Gerekirse sonra `.env` üzerinden değiştirilebilir, sözleşme değişmez.


### Aktif SUMO Kavşak Kimlikleri (tls_id)
- cluster_1295374282_1295466141_9650452537 (Izmit Merkez Bati Kavsagi, programlar: 0, 1, 2)
- cluster_2361311906_2361311907 (Izmit Merkez Ana Kavsak, programlar: 0, 1, 2)
- cluster_4883607431_8149761648 (Izmit Merkez Dogu Kavsagi, programlar: 0, 1, 2)