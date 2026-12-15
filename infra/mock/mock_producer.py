import json, os, random, time
from pathlib import Path
from confluent_kafka import Producer


def load_env(path: Path):
    if path.exists():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


load_env(Path(__file__).resolve().parents[2] / ".env")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "traffic.raw")
SCENARIO = os.getenv("MOCK_SCENARIO", "S1")
MODE = os.getenv("MOCK_MODE", "adaptive")
SEED = int(os.getenv("MOCK_SEED", "1"))

# Gercek tls_id'ler sumo/tls_map.yaml dosyasindan gelecek, simdilik sahte.
JUNCTIONS = {
    "K1": "cluster_111_222_#1more",
    "K2": "cluster_333_444_#2more",
    "K3": "cluster_555_666_#1more",
}

random.seed(SEED)
producer = Producer({"bootstrap.servers": BOOTSTRAP})


def make_msg(sim_t: float, junction: str, tls_id: str) -> dict:
    # Her 60 sn'nin son 20 saniyesinde K2'de yapay yogunluk patlamasi
    surge = junction == "K2" and (sim_t % 60) >= 40
    queue = random.randint(12, 25) if surge else random.randint(0, 8)
    return {
        "ts_sim": sim_t,
        "ts_produced_ms": int(time.time() * 1000),
        "junction": junction,
        "tls_id": tls_id,
        "queue_length": queue,
        "waiting_time": round(queue * random.uniform(1.5, 2.5), 2),
        "mean_speed": round(max(0.5, 12 - queue * 0.5 + random.uniform(-1, 1)), 2),
        "occupancy": round(min(1.0, queue / 30 + random.uniform(0, 0.1)), 3),
        "scenario": SCENARIO,
        "mode": MODE,
        "seed": SEED,
    }


sim_t = 0.0
print(f"Mock producer basladi -> {BOOTSTRAP} / {TOPIC}")
while True:
    for j, tls in JUNCTIONS.items():
        m = make_msg(sim_t, j, tls)
        producer.produce(TOPIC, key=j, value=json.dumps(m).encode("utf-8"))
    producer.poll(0)
    sim_t += 1.0
    time.sleep(1)
