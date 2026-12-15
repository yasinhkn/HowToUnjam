# HowToUnjam

Gerçek zamanlı trafik akışı analizi ve adaptif sinyal kontrolü simülasyon projesi.

## Ortam ve Sürümler
- **Python:** 3.11
- **SUMO:** Eclipse SUMO 1.29.0 (traci==1.29.0, sumolib==1.29.0)
- **Kafka:** apache/kafka:3.8.0 (KRaft)
- **Spark:** 3.5.3
- **ClickHouse / Grafana:** Sabit Docker imaj etiketleri (infra/docker-compose.yml)

## Kurulum
1. py -3.11 -m venv .venv ve sanal ortamı etkinleştirin.
2. pip install -r requirements.txt ile bağımlılıkları kurun.
3. .env.example dosyasını .env olarak kopyalayın.
4. Altyapı servisleri için docker compose -f infra/docker-compose.yml --env-file .env up -d
