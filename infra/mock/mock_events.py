"""Sahte control.events mesajlari (kopru yokken events-sink servisini test etmek icin).
Her 20 saniyede bir kavsakta plan degisikligi uretir."""
import json, os, random, time
from pathlib import Path
from confluent_kafka import Producer

ROOT = Path(__file__).resolve().parents[2]


def load_env(path: Path):
    if path.exists():
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


load_env(ROOT / ".env")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_EVENTS", "control.events")
RUN_ID = os.getenv("MOCK_RUN_ID", "S1_adaptive_seed1")
TLS = {
    "K1": "cluster_2345240875_308826292_4622053952_4622053954",
    "K2": "cluster_4622053955_4622053956_4622053957_4622053958",
    "K3": "cluster_12862006207_305208272_4622053966_4622053968_#1more",
}
current = {j: "fixed" for j in TLS}
producer = Producer({"bootstrap.servers": BOOTSTRAP})
print(f"Mock events basladi -> {BOOTSTRAP} / {TOPIC}")
sim_t = 100.0
while True:
    j = random.choice(list(TLS))
    old = current[j]
    new = "fixed" if old != "fixed" else random.choice(["prio_g1", "prio_g2"])
    current[j] = new
    now = int(time.time() * 1000)
    ev = {
        "run_id": RUN_ID, "kind": "applied", "junction": j, "tls_id": TLS[j],
        "old_program": old, "new_program": new,
        "level": "high" if new != "fixed" else "low", "reason": "mock",
        "ts_sim_recv": sim_t, "ts_sim_applied": sim_t + 1,
        "produced_ms": now - 22000, "decided_ms": now - 21500,
        "received_ms": now - 21000, "applied_ms": now,
    }
    producer.produce(TOPIC, key=j, value=json.dumps(ev).encode("utf-8"))
    producer.flush()
    print(f"{j}: {old} -> {new}")
    sim_t += 20
    time.sleep(20)
