"""SUMO <-> Kafka köprüsü. Depo kökünden çalıştır:
  python -m bridge.main --scenario S1 --mode fixed --seed 1 --kafka off
"""
import argparse
import json
import sys
import time
from pathlib import Path

import traci
import yaml
from sumolib import checkBinary

from common.settings import get, load_env

load_env()
PROGRAMS = {"fixed", "prio_g1", "prio_g2"}


def now_ms():
    return int(time.time() * 1000)


class Bus:
    """Kafka yayını ve komut dinleme. enabled=False ise hiçbir şey yapmaz."""

    def __init__(self, enabled, run_id, listen):
        self.enabled, self.errors, self.sent, self.consumer = enabled, 0, 0, None
        if not enabled:
            return
        from confluent_kafka import (OFFSET_END, Consumer, KafkaException, Producer,
                                     TopicPartition)
        from confluent_kafka.admin import AdminClient, NewTopic

        bootstrap = get("KAFKA_BOOTSTRAP", "localhost:9092")
        self.topics = {
            "raw": get("TOPIC_RAW", "traffic.raw"),
            "ind": get("TOPIC_INDICATORS", "traffic.indicators"),
            "cmd": get("TOPIC_COMMANDS", "control.commands"),
            "events": get("TOPIC_EVENTS", "control.events"),
        }
        admin = AdminClient({"bootstrap.servers": bootstrap})
        try:
            admin.list_topics(timeout=10)
        except KafkaException as ex:
            sys.exit(f"Kafka'ya ulaşılamadı ({bootstrap}): {ex}")
        new = [NewTopic(t, num_partitions=1, replication_factor=1) for t in self.topics.values()]
        for name, fut in admin.create_topics(new).items():
            try:
                fut.result(timeout=15)
            except Exception as ex:
                if "ALREADY_EXISTS" not in str(ex):
                    print(f"topic {name}: {ex}")

        self.producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 20})
        if listen:
            self.consumer = Consumer({"bootstrap.servers": bootstrap,
                                      "group.id": f"bridge-{run_id}",
                                      "enable.auto.commit": False})
            self.consumer.assign([TopicPartition(self.topics["cmd"], 0, OFFSET_END)])

    def _cb(self, err, _msg):
        if err is not None:
            self.errors += 1

    def send(self, kind, key, obj):
        if not self.enabled:
            return
        data = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        topic = self.topics[kind]
        try:
            self.producer.produce(topic, key=key, value=data, on_delivery=self._cb)
        except BufferError:
            self.producer.poll(0.5)
            self.producer.produce(topic, key=key, value=data, on_delivery=self._cb)
        self.producer.poll(0)
        self.sent += 1

    def commands(self, run_id):
        out = []
        while self.consumer is not None:
            msg = self.consumer.poll(0)
            if msg is None:
                break
            if msg.error():
                continue
            try:
                c = json.loads(msg.value())
            except ValueError:
                continue
            if c.get("run_id") == run_id:
                c["_received_ms"] = now_ms()
                out.append(c)
        return out

    def close(self):
        if self.enabled:
            self.producer.flush(10)
            if self.consumer is not None:
                self.consumer.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--mode", required=True, choices=["fixed", "adaptive"])
    ap.add_argument("--seed", type=int, required=True)
    ap.add_argument("--kafka", choices=["on", "off"], default="on")
    ap.add_argument("--dump-raw", action="store_true", help="ham veriyi results/<run>/raw.jsonl'a da yaz")
    ap.add_argument("--speed", type=float, default=None, help="0 = sınırsız")
    ap.add_argument("--max-sim-s", type=int, default=5400)
    a = ap.parse_args()

    run_id = f"{a.scenario}_{a.mode}_seed{a.seed}"
    speed = a.speed if a.speed is not None else get("SPEED_FACTOR", "0", float)
    out = Path("results") / run_id
    out.mkdir(parents=True, exist_ok=True)
    tmap = yaml.safe_load(open(get("TLS_MAP", "sumo/tls_map.yaml"), encoding="utf-8"))["junctions"]
    bus = Bus(a.kafka == "on", run_id, listen=(a.mode == "adaptive"))

    traci.start([checkBinary(get("SUMO_BINARY", "sumo")), "-c", get("SUMO_CFG", "sumo/base.sumocfg"),
                 "-r", f"sumo/routes/{a.scenario}.rou.xml", "--seed", str(a.seed),
                 "--tripinfo-output", str(out / "tripinfo.xml"),
                                  "--statistic-output", str(out / "summary.xml"),
                 "--queue-output", str(out / "queue.xml"),
                 "--no-step-log", "--no-warnings"])

    lanes, length = {}, {}
    for j, info in tmap.items():
        for g in ("g1", "g2"):
            ls = [f"{e}_{i}" for e in info["groups"][g] for i in range(traci.edge.getLaneNumber(e))]
            lanes[(j, g)] = ls
            for lane in ls:
                length[lane] = traci.lane.getLength(lane)
        # iki modda da aynı başlangıç: fixed program, faz 0
        traci.trafficlight.setProgram(info["tls_id"], "fixed")
        traci.trafficlight.setPhase(info["tls_id"], 0)

    def stats(ls):
        n = halt = 0
        wait = spd = occ_len = tot_len = 0.0
        for lane in ls:
            k = traci.lane.getLastStepVehicleNumber(lane)
            halt += traci.lane.getLastStepHaltingNumber(lane)
            tot_len += length[lane]
            if k:
                n += k
                wait += traci.lane.getWaitingTime(lane)
                spd += traci.lane.getLastStepMeanSpeed(lane) * k
                occ_len += traci.lane.getLastStepLength(lane) * k
        return {"queue_length": halt, "veh_count": n,
                "waiting_time": round(wait / n, 2) if n else 0.0,
                "mean_speed": round(spd / n, 2) if n else None,
                "occupancy": round(occ_len / tot_len, 3) if tot_len else 0.0}

    program = {j: "fixed" for j in tmap}
    prev_ph = {j: 0 for j in tmap}
    pending = {}
    ev_file = open(out / "control_events.jsonl", "w", encoding="utf-8")
    raw_file = open(out / "raw.jsonl", "w", encoding="utf-8") if a.dump_raw else None
    t0 = next_tick = time.monotonic()
    sim_t, steps = 0.0, 0
    try:
        while traci.simulation.getMinExpectedNumber() > 0 and sim_t < a.max_sim_s:
            traci.simulationStep()
            sim_t, steps = traci.simulation.getTime(), steps + 1
            ts = now_ms()
            phase = {j: traci.trafficlight.getPhase(info["tls_id"]) for j, info in tmap.items()}

            if bus.enabled or raw_file:
                for j, info in tmap.items():
                    for g in ("g1", "g2"):
                        rec = {"schema": 1, "run_id": run_id, "scenario": a.scenario,
                               "mode": a.mode, "seed": a.seed, "junction": j,
                               "tls_id": info["tls_id"], "group": g, "ts_sim": sim_t,
                               "ts_produced_ms": ts, **stats(lanes[(j, g)]),
                               "program": program[j], "phase": phase[j]}
                        bus.send("raw", j, rec)
                        if raw_file:
                            raw_file.write(json.dumps(rec) + "\n")

            for c in bus.commands(run_id):
                if c.get("junction") in tmap:
                    pending[c["junction"]] = {"cmd": c, "recv_sim": sim_t}

            for j in list(pending):
                cmd, tid = pending[j]["cmd"], tmap[j]["tls_id"]
                target = cmd.get("program_id")
                if target not in PROGRAMS or target == program[j]:
                    del pending[j]
                    continue
                if phase[j] == 0 and prev_ph[j] != 0:      # çevrim başı
                    traci.trafficlight.setProgram(tid, target)
                    traci.trafficlight.setPhase(tid, 0)
                    applied, recv, src = now_ms(), cmd["_received_ms"], cmd.get("produced_ms")
                    ev = {"schema": 1, "run_id": run_id, "kind": "applied", "junction": j,
                          "tls_id": tid, "old_program": program[j], "new_program": target,
                          "level": cmd.get("level"), "reason": cmd.get("reason"),
                          "ts_sim_recv": pending[j]["recv_sim"], "ts_sim_applied": sim_t,
                          "produced_ms": src, "decided_ms": cmd.get("decided_ms"),
                          "received_ms": recv, "applied_ms": applied,
                          "pipeline_latency_ms": recv - src if src else None,
                          "apply_wait_ms": applied - recv,
                          "latency_ms": applied - src if src else None}
                    ev_file.write(json.dumps(ev) + "\n")
                    bus.send("events", j, ev)
                    program[j], phase[j] = target, 0
                    del pending[j]
            prev_ph = phase

            if speed > 0:
                next_tick += 1.0 / speed
                delay = next_tick - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
    finally:
        traci.close()
        ev_file.close()
        if raw_file:
            raw_file.close()
        bus.close()
    print(f"{run_id}: sim={sim_t:.0f} s, adım={steps}, mesaj={bus.sent}, "
          f"hata={bus.errors}, süre={time.monotonic() - t0:.1f} s")


if __name__ == "__main__":
    main()