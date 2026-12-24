"""Karar servisi: traffic.indicators -> eşik mantığı -> control.commands.

Analiz (Spark) ve kontrol katmanı ayrıdır: bu servis yalnızca göstergeleri okur,
komut üretir. Planı uygulayan taraf köprüdür (TraCI).
"""
import json
import os
import signal
import sys
import time

import yaml

from decision.logic import GROUPS, JunctionController, Params

GC_AGE_MS = 60_000


def load_params(path):
    cfg = yaml.safe_load(open(path, encoding="utf-8"))["params"]
    if "prio_groups" in cfg:
        cfg["prio_groups"] = tuple(cfg["prio_groups"])
    return Params(**cfg)


class DecisionService:
    """Kafka'dan bağımsız çekirdek: handle(gösterge) -> komut listesi."""

    def __init__(self, params, speed_factor=1.0, now_ms=None):
        self.params = params
        self.speed = speed_factor
        self.now_ms = now_ms or (lambda: int(time.time() * 1000))
        self.ctrl = {}      # (run_id, junction) -> JunctionController
        self.pending = {}   # (run_id, junction, window_end_ms) -> {grup: gösterge}
        self.t0 = {}        # run_id -> ilk pencere sonu (sim zamanı tahmini için)

    def _sim_time(self, ind):
        if ind.get("last_ts_sim") is not None:
            return float(ind["last_ts_sim"])
        # last_ts_sim yoksa: duvar saatinden tahmin (hız faktörü ile)
        t0 = self.t0.setdefault(ind["run_id"], ind["window_end_ms"])
        return (ind["window_end_ms"] - t0) / 1000.0 * self.speed

    def _gc(self, now_window_ms):
        for k in [k for k in self.pending if k[2] < now_window_ms - GC_AGE_MS]:
            del self.pending[k]

    def handle(self, ind):
        run = ind.get("run_id") or ""
        if "_adaptive_" not in run:          # sabit zamanlı koşulara komut gönderme
            return []
        g = ind.get("group")
        if g not in GROUPS:
            return []
        j, wend = ind["junction"], ind["window_end_ms"]
        slot = self.pending.setdefault((run, j, wend), {})
        slot[g] = ind
        self._gc(wend)
        if len(slot) < len(GROUPS):
            return []
        del self.pending[(run, j, wend)]

        queues = {x: float(slot[x].get("avg_queue") or 0.0) for x in GROUPS}
        ctrl = self.ctrl.setdefault((run, j), JunctionController(j, self.params))
        cmd = ctrl.update(queues, self._sim_time(ind))
        if not cmd:
            return []
        cmd.update({
            "schema": 1, "run_id": run, "tls_id": ind.get("tls_id"),
            "produced_ms": max(int(slot[x].get("last_ts_produced_ms") or 0) for x in GROUPS),
            "decided_ms": self.now_ms(),
        })
        return [cmd]


def main():
    from confluent_kafka import Consumer, Producer

    boot = os.environ["KAFKA_BOOTSTRAP"]
    t_in, t_out = os.environ["TOPIC_INDICATORS"], os.environ["TOPIC_COMMANDS"]
    params = load_params(os.getenv("DECISION_CONFIG", "decision/config.yaml"))
    svc = DecisionService(params, float(os.getenv("DECISION_SPEED_FACTOR", "1")))

    consumer = Consumer({"bootstrap.servers": boot, "group.id": "decision-service",
                         "auto.offset.reset": "latest", "enable.auto.commit": False})
    consumer.subscribe([t_in])
    producer = Producer({"bootstrap.servers": boot, "linger.ms": 5})
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    print(f"karar servisi basladi: {t_in} -> {t_out}  parametreler: {params}", flush=True)

    while running:
        msg = consumer.poll(0.5)
        producer.poll(0)
        if msg is None:
            continue
        if msg.error():
            print(f"Kafka hatasi: {msg.error()}", flush=True)
            continue
        try:
            cmds = svc.handle(json.loads(msg.value().decode("utf-8")))
        except Exception as exc:
            print(f"Bozuk gosterge atlandi: {exc}", flush=True)
            continue
        for c in cmds:
            producer.produce(t_out, key=c["junction"], value=json.dumps(c, separators=(",", ":")).encode())
            print(f"komut: {c['run_id']} {c['junction']} -> {c['program_id']} ({c['reason']})", flush=True)
    producer.flush(5)
    consumer.close()


if __name__ == "__main__":
    main()
