"""Kafka/Spark/Docker olmadan uçtan uca duman testi.

Gerçek köprü kodunu (bridge/main.py) ve gerçek karar servisini (decision/service.py)
çalıştırır; Kafka+Spark yerine bellek içi bir yol kullanır (5 sn'lik pencereler).
Çıktılar results/<senaryo>_adaptive_seed<n>/ altına, gerçek koşularla aynı biçimde yazılır.
"""
import argparse
import statistics as st
import sys
import time

import bridge.main as bridge_main
from decision.service import DecisionService, load_params

WINDOW_S = 5


class LoopbackBus:
    enabled = True

    def __init__(self, svc):
        self.svc, self.sent, self.errors = svc, 0, 0
        self.cur, self.buf, self.cmds, self.events = None, {}, [], []

    def _flush(self):
        for (j, g), rs in self.buf.items():
            speeds = [r["mean_speed"] for r in rs if r["mean_speed"] is not None]
            ind = {
                "run_id": rs[0]["run_id"], "junction": j, "tls_id": rs[0]["tls_id"], "group": g,
                "window_end_ms": (self.cur + 1) * WINDOW_S * 1000,
                "avg_queue": st.mean(r["queue_length"] for r in rs),
                "avg_waiting": st.mean(r["waiting_time"] for r in rs),
                "avg_speed": st.mean(speeds) if speeds else None,
                "avg_occupancy": st.mean(r["occupancy"] for r in rs),
                "n_records": len(rs),
                "last_ts_produced_ms": max(r["ts_produced_ms"] for r in rs),
                "last_ts_sim": max(r["ts_sim"] for r in rs),
            }
            self.cmds += self.svc.handle(ind)
        self.buf = {}

    def send(self, kind, key, obj):
        self.sent += 1
        if kind == "events":
            self.events.append(obj)
            return
        w = int(obj["ts_sim"] // WINDOW_S)
        if self.cur is not None and w > self.cur:
            self._flush()
        self.cur = w
        self.buf.setdefault((obj["junction"], obj["group"]), []).append(obj)

    def commands(self, run_id):
        out, self.cmds = self.cmds, []
        for c in out:
            c["_received_ms"] = int(time.time() * 1000)
        return [c for c in out if c.get("run_id") == run_id]

    def close(self):
        pass


def run_one(scenario, seed):
    svc = DecisionService(load_params("decision/config.yaml"), 1.0)
    bridge_main.Bus = lambda enabled, run_id, listen: LoopbackBus(svc)
    sys.argv = ["bridge.main", "--scenario", scenario, "--mode", "adaptive", "--seed", str(seed),
                "--kafka", "on", "--speed", "0"]
    bridge_main.main()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenarios", nargs="+", default=["S1", "S2", "S3"])
    ap.add_argument("--seeds", nargs="+", type=int, default=[1, 2, 3, 4, 5])
    a = ap.parse_args()
    for s in a.scenarios:
        for seed in a.seeds:
            run_one(s, seed)
