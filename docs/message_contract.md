# Mesaj sözleşmesi (schema 1)

UTF-8 JSON. `*_ms` = Unix epoch milisaniye (duvar saati), `ts_sim` = SUMO saniyesi.
Kafka anahtarı (key) = `junction`. Her topic tek partition.

- **junction:** K1, K2, K3 (batıdan doğuya, bkz. `sumo/tls_map.yaml`)
- **group:** `g1` = ana cadde yaklaşmaları (iki yön), `g2` = yan sokak yaklaşmaları
- **program:** `fixed`, `prio_g1` (g1'e uzun yeşil), `prio_g2` (g2'ye uzun yeşil)

## traffic.raw (köprü → Spark): saniyede kavşak × grup başına 1 mesaj

```json
{"schema":1,"run_id":"S2_adaptive_seed3","scenario":"S2","mode":"adaptive","seed":3,
 "junction":"K1","tls_id":"cluster_...","group":"g1","ts_sim":340.0,
 "ts_produced_ms":1765634000123,"queue_length":7,"veh_count":12,"waiting_time":11.9,
 "mean_speed":3.2,"occupancy":0.31,"program":"fixed","phase":2}
```

| Alan | Anlam |
|---|---|
| queue_length | Duran araç sayısı (hız < 0,1 m/s) |
| veh_count | Gruptaki toplam araç |
| waiting_time | Araç başına ortalama bekleme (s), araç yoksa 0 |
| mean_speed | Araç ağırlıklı ortalama hız (m/s), araç yoksa `null` |
| occupancy | Araç uzunlukları toplamı / şerit uzunlukları toplamı (0–1) |

Spark penceresi `ts_produced_ms` üzerinden kurulur.

## traffic.indicators (Spark → karar servisi + ClickHouse)

Anahtar `junction`. Alanlar: `run_id`, `junction`, `tls_id`, `group`, `window_start_ms`,
`window_end_ms`, `avg_queue`, `avg_waiting`, `avg_speed`, `avg_occupancy`, `n_records`,
`last_ts_produced_ms` (penceredeki en büyük `ts_produced_ms`), `processed_at_ms`.

## control.commands (karar servisi → köprü)

`run_id`, `junction`, `tls_id`, `program_id`, `level` (`low`/`mid`/`high`), `reason`,
`produced_ms` (kararı tetikleyen `last_ts_produced_ms`'den devralınır), `decided_ms`.

## control.events (köprü → ClickHouse), plan uygulandığında

`run_id`, `kind` (`applied`), `junction`, `tls_id`, `old_program`, `new_program`, `level`,
`reason`, `ts_sim_recv`, `ts_sim_applied`, `produced_ms`, `decided_ms`, `received_ms`,
`applied_ms`.

Gecikme tanımları:
- `pipeline_latency_ms` = received_ms − produced_ms (SUMO okuma → komutun köprüye ulaşması)
- `apply_wait_ms` = applied_ms − received_ms (çevrim başını bekleme)
- `latency_ms` = applied_ms − produced_ms (uçtan uca)

## Bilinen sınırlama: karar servisinin minimum kontrol aralığı

`traffic.indicators` sözleşmesinde `last_ts_sim` alanı bulunmamaktadır. Karar servisi bu nedenle minimum kontrol aralığı (`min_interval_s`) hesabını SUMO simülasyon saatinden doğrudan yapamaz; mevcut uygulamada aralık duvar saati zaman damgalarından tahmin edilir. Simülasyon hızı gerçek zamanlı hızdan farklı olduğunda veya koşu duraklatıldığında bu tahmin simülasyon zamanı ile birebir örtüşmeyebilir. Bu, mevcut mesaj sözleşmesinin bilinen sınırlamasıdır; teslim sürümünde kod veya mesaj şeması değiştirilmemiştir.
