"""Sahte traffic.raw verisi (docs/message_contract.md, schema 1).
Saniyede kavsak x grup (g1/g2) basina 1 mesaj."""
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
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "traffic.raw")
SCENARIO = os.getenv("MOCK_SCENARIO", "S1")
MODE = os.getenv("MOCK_MODE", "adaptive")
SEED = int(os.getenv("MOCK_SEED", "1"))
RUN_ID = f"{SCENARIO}_{MODE}_seed{SEED}"

FALLBACK = {
    "K1": "cluster_2345240875_308826292_4622053952_4622053954",
    "K2": "cluster_4622053955_4622053956_4622053957_4622053958",
    "K3": "cluster_12862006207_305208272_4622053966_4622053968_#1more",
}


def load_tls():
    try:
        import yaml
        data = yaml.safe_load((ROOT / "sumo" / "tls_map.yaml").read_text(encoding="utf-8"))
        return {k: v["tls_id"] for k, v in data["junctions"].items()}
    except Exception:
        return FALLBACK


JUNCTIONS = load_tls()
random.seed(SEED)
producer = Producer({"bootstrap.servers": BOOTSTRAP})


def make_msg(sim_t, junction, tls_id, group):
    surge = junction == "K2" and group == "g1" and (sim_t % 60) >= 40
    if group == "g1":
        queue = random.randint(12, 25) if surge else random.randint(0, 8)
    else:
        queue = random.randint(0, 4)
    veh = queue + random.randint(0, 6)
    return {
        "schema": 1, "run_id": RUN_ID, "scenario": SCENARIO, "mode": MODE, "seed": SEED,
        "junction": junction, "tls_id": tls_id, "group": group,
        "ts_sim": sim_t, "ts_produced_ms": int(time.time() * 1000),
        "queue_length": queue, "veh_count": veh,
        "waiting_time": round(queue * random.uniform(1.5, 2.5), 2) if veh else 0.0,
        "mean_speed": round(max(0.5, 12 - queue * 0.5 + random.uniform(-1, 1)), 2) if veh else None,
        "occupancy": round(min(1.0, queue / 30 + random.uniform(0, 0.1)), 3),
        "program": "fixed", "phase": random.randint(0, 3),
    }


sim_t = 0.0
print(f"Mock producer basladi -> {BOOTSTRAP} / {TOPIC} / run_id={RUN_ID}")
while True:
    for j, tls in JUNCTIONS.items():
        for g in ("g1", "g2"):
            m = make_msg(sim_t, j, tls, g)
            producer.produce(TOPIC, key=j, value=json.dumps(m).encode("utf-8"))
    producer.poll(0)
    sim_t += 1.0
    time.sleep(1)
